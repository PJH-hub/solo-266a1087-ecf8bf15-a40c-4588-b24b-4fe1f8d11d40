"""局部逻辑备份核心（支持按表版本的差量导出）。

一致性方案（PostgreSQL 快照隔离）
--------------------------------
1. 用一个独立的“快照持有连接”开启 REPEATABLE READ 事务并执行
   pg_export_snapshot()，得到全库一致快照 ID，并保持该事务打开；
2. 版本核对（table_versions）与批次存在性检查都在【快照持有事务】内完成，
   因此“核对所用版本”与“COPY 所导数据”严格来自同一个快照，快照建立后提交的
   写入既改不了读到的版本，也进不了备份；
3. 每张需要导出的表用独立工作连接并行导出，工作连接也开启 REPEATABLE READ，
   并以 SET TRANSACTION SNAPSHOT '<id>' 绑定到同一个快照；
4. 版本与客户端附上的旧版本相同的表直接跳过：不发起 COPY、也不做行数扫描；
5. 某张表失败后只重试该表：新连接重新绑定同一个快照（持有事务始终未提交），
   数据版本不变，仍读原快照；
6. 需要导出的表全部成功才打包 ZIP；任一表重试后仍失败，直接报错，不返回残缺备份。

完整 / 差量
-----------
* 请求未附 known_versions：完整模式，两张表都导出，ZIP 含两份 CSV；
* 附上旧版本：差量模式，ZIP 只放版本有变的表（同名 CSV，可替换旧文件）；
  版本变化但表已删空时，仍导出只有表头的 CSV；两表都未变时返回空 ZIP，
  并在响应中列出可沿用的旧文件。
"""
from __future__ import annotations

import io
import logging
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool

from app.schemas import BackupRequest, TableName
from app.versioning import VERSIONED_TABLES, read_table_versions

logger = logging.getLogger("backup_api")

# ZIP 内文件顺序即导入顺序：先父表（外键被引用方），后子表
TABLE_SPECS: dict[TableName, dict[str, object]] = {
    "work_orders": {
        "columns": ["id", "batch_no", "product_code", "quantity",
                    "status", "created_at"],
        "csv": "01_work_orders.csv",
    },
    "inspection_records": {
        "columns": ["id", "work_order_id", "batch_no", "inspector",
                    "result", "defect_note", "inspected_at"],
        "csv": "02_inspection_records.csv",
    },
}

MAX_ATTEMPTS = 2  # 初次 + 仅一次重试
FAULT_ROW_THRESHOLD = 4  # 结果集第 4 行注入失败，模拟“导出中途”失败


class ExportError(RuntimeError):
    """表导出最终失败（重试后仍失败）。"""

    def __init__(self, tables: list[str], attempts: int, last_error: str):
        self.tables = tables
        self.attempts = attempts
        self.last_error = last_error
        super().__init__(
            f"表 {','.join(tables)} 导出失败（已尝试 {attempts} 次）: {last_error}"
        )


class BatchNotFoundError(LookupError):
    """完整模式下批次在两张表中都没有任何数据。"""

    def __init__(self, batch_no: str):
        self.batch_no = batch_no
        super().__init__(f"批次 {batch_no} 不存在或无数据")


@dataclass
class TableResult:
    table: TableName
    csv_buffer: io.BytesIO | None  # 版本命中被跳过时为 None
    rows: int | None
    attempts: int | None
    csv_name: str
    exported: bool
    version: int
    previous_version: int | None

    @property
    def skipped(self) -> bool:
        return not self.exported


@dataclass
class ExportOutcome:
    zip_buffer: io.BytesIO
    snapshot_id: str
    results: list[TableResult]
    versions: dict[str, int]
    export_mode: str
    reused_files: list[str] = field(default_factory=list)


def _export_once(
    pool: ConnectionPool,
    snapshot_id: str,
    table: TableName,
    batch_no: str,
    inject_fault: bool,
) -> tuple[io.BytesIO, int]:
    """在独立连接上绑定指定快照，导出单张表的一个批次，返回 (CSV 字节流, 行数)。

    表已删空时 COPY 只输出表头，返回行数 0 —— 差量场景下用它替换旧文件。
    inject_fault=True 时在本事务置位 GUC，让数据库函数在第 4 行中断 COPY。
    """
    spec = TABLE_SPECS[table]
    columns: list[str] = spec["columns"]  # type: ignore[assignment]
    col_expr = sql.SQL(", ").join(map(sql.Identifier, columns))

    with pool.connection() as conn:
        # 工作事务：可重复读 + 绑定共享快照，保证与其他表读同一版本
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        conn.execute(
            sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                sql.Literal(snapshot_id)
            )
        )

        if inject_fault:
            # SET LOCAL 仅本事务有效，回滚后不会污染连接池中的连接。
            # 函数在结果集第 4 行抛错，真实中断本次 COPY。
            conn.execute("SELECT set_config('app.fail_table', %s, true)", (table,))

        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE batch_no = %s").format(
                    sql.Identifier(table)
                ),
                (batch_no,),
            )
            row_count = cur.fetchone()[0]

            if inject_fault:
                # 窗口函数不能直接出现在 WHERE，先在子查询里按目标批次编号，
                # 再在外层让前 3 行通过、第 4 行触发 app_maybe_fail()，
                # 以此模拟“导出中途”失败。
                inner = sql.SQL(
                    "SELECT {cols}, row_number() OVER () AS rn "
                    "FROM {tbl} WHERE batch_no = %s"
                ).format(cols=col_expr, tbl=sql.Identifier(table))
                query = sql.SQL(
                    "COPY (SELECT {cols} FROM ({inner}) export_base "
                    "WHERE rn < {n} OR app_maybe_fail()) TO STDOUT "
                    "WITH (FORMAT csv, HEADER true)"
                ).format(
                    cols=col_expr,
                    inner=inner,
                    n=sql.Literal(FAULT_ROW_THRESHOLD),
                )
            else:
                query = sql.SQL(
                    "COPY (SELECT {cols} FROM {tbl} WHERE batch_no = %s) "
                    "TO STDOUT WITH (FORMAT csv, HEADER true)"
                ).format(cols=col_expr, tbl=sql.Identifier(table))

            buf = io.BytesIO()
            with cur.copy(query, (batch_no,)) as cp:
                for chunk in cp:
                    buf.write(chunk)
            buf.seek(0)

        conn.execute("COMMIT")

    logger.info(
        "表 %s 导出完成 batch=%s rows=%s snapshot=%s fault=%s",
        table, batch_no, row_count, snapshot_id, inject_fault,
    )
    return buf, row_count


def _export_with_retry(
    pool: ConnectionPool,
    snapshot_id: str,
    table: TableName,
    req: BackupRequest,
    version: int,
    previous_version: int | None,
) -> TableResult:
    """单表导出，失败时只重试该表一次，重试仍绑定原快照。

    fail_times 语义（由 API 层控制每次尝试是否注入，DB 函数只管抛错）：
      * 1：仅第 1 次尝试注入 → 首次失败、重试成功；
      * 2：两次尝试都注入   → 重试仍失败，最终报错，不产生备份。
    """
    inject = req.fail_table == table
    fail_times = req.fail_times if inject else 0
    last_error: Exception | None = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            # 每次尝试都是新事务、新连接，重新绑定同一个快照；
            # 是否注入故障只取决于当前尝试序号与 fail_times。
            buf, row_count = _export_once(
                pool, snapshot_id, table, req.batch_no,
                inject_fault=inject and attempt <= fail_times,
            )
            return TableResult(
                table=table,
                csv_buffer=buf,
                rows=row_count,
                attempts=attempt,
                csv_name=TABLE_SPECS[table]["csv"],  # type: ignore[arg-type]
                exported=True,
                version=version,
                previous_version=previous_version,
            )
        except psycopg.Error as exc:
            last_error = exc
            logger.warning(
                "表 %s 第 %s 次导出失败 batch=%s: %s",
                table, attempt, req.batch_no, str(exc).strip(),
            )

    raise ExportError([table], MAX_ATTEMPTS, str(last_error).strip())


def export_batch(pool: ConnectionPool, req: BackupRequest) -> ExportOutcome:
    """导出一个批次，返回 ZIP、快照 ID、各表结果与当前版本。

    流程（全部版本判断与导出共用同一个快照）：
      1. 快照持有事务 BEGIN REPEATABLE READ + pg_export_snapshot()；
      2. 在持有事务内读取两表当前版本；
      3. 完整模式（未附版本）：在同一快照内做行数检查，两表皆空 → 404；
      4. 差量模式：版本与旧值相同的表跳过（不 COPY、不 count），其余并行导出；
      5. 失败表仅在原快照重试一次；仍失败则抛 ExportError，不打包任何文件；
      6. 完整模式 ZIP 含两份 CSV；差量模式 ZIP 只含变化表的同名 CSV。

    持有连接用 getconn/putconn 显式管理：不能用 ``with pool.connection()``，
    因为其退出时的 ``with conn`` 会在成功路径上 COMMIT，提前释放导出快照；
    这里在全部工作连接（含重试）结束后才显式 COMMIT，任何异常路径都 ROLLBACK。
    """
    known = req.known_version_map()
    export_mode = "delta" if known is not None else "full"

    # 快照持有连接：getconn 取出后手动掌控事务，整个导出期间保持快照打开
    holder = pool.getconn()
    try:
        holder.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        snapshot_id = holder.execute("SELECT pg_export_snapshot()").fetchone()[0]
        logger.info(
            "导出开始 batch=%s mode=%s snapshot=%s",
            req.batch_no, export_mode, snapshot_id,
        )

        # 版本核对与导出读同一个快照
        current_versions = read_table_versions(holder, req.batch_no)

        if export_mode == "full":
            # 与历史行为一致：未附版本时，批次在两表都为空返回 404。
            # 检查在快照持有事务内执行，与后续导出看到的行数完全一致。
            with holder.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM work_orders WHERE batch_no = %s",
                    (req.batch_no,),
                )
                wo_count = cur.fetchone()[0]
                cur.execute(
                    "SELECT count(*) FROM inspection_records WHERE batch_no = %s",
                    (req.batch_no,),
                )
                ir_count = cur.fetchone()[0]
            if wo_count == 0 and ir_count == 0:
                holder.execute("ROLLBACK")
                raise BatchNotFoundError(req.batch_no)

        # 决定每张表：版本命中（严格相等）则跳过，否则需要导出
        skipped: list[TableName] = []
        to_export: list[TableName] = []
        for table in TABLE_SPECS:
            previous = known.get(table) if known is not None else None
            if previous is not None and previous == current_versions[table]:
                skipped.append(table)  # type: ignore[arg-type]
            else:
                to_export.append(table)  # type: ignore[arg-type]

        results: list[TableResult] = []
        for table in skipped:
            logger.info(
                "表 %s 版本命中 v=%s，跳过 COPY 与行数扫描 batch=%s",
                table, current_versions[table], req.batch_no,
            )
            results.append(
                TableResult(
                    table=table,
                    csv_buffer=None,
                    rows=None,
                    attempts=None,
                    csv_name=TABLE_SPECS[table]["csv"],  # type: ignore[arg-type]
                    exported=False,
                    version=current_versions[table],
                    previous_version=known.get(table) if known is not None else None,
                )
            )

        failures: list[ExportError] = []
        if to_export:
            # 需要导出的表仍并行读（单表时线程池只跑一个任务）
            with ThreadPoolExecutor(
                max_workers=len(to_export), thread_name_prefix="export"
            ) as pool_exec:
                futures = {
                    table: pool_exec.submit(
                        _export_with_retry,
                        pool, snapshot_id, table, req,
                        current_versions[table],
                        known.get(table) if known is not None else None,
                    )
                    for table in to_export
                }
                for table, future in futures.items():
                    try:
                        results.append(future.result())
                    except ExportError as exc:
                        failures.append(exc)

        if failures:
            # 显式回滚持有事务、释放快照；不打包、不返回任何文件
            failed_tables: list[str] = []
            for failure in failures:
                failed_tables.extend(failure.tables)
            logger.error(
                "导出终止 batch=%s 失败表=%s（不产生备份文件）",
                req.batch_no, failed_tables,
            )
            raise ExportError(
                failed_tables,
                max(f.attempts for f in failures),
                "; ".join(f.last_error for f in failures),
            )

        # 顺序固定：父表在前、子表在后，即 ZIP 内的导入顺序
        results.sort(key=lambda r: list(VERSIONED_TABLES).index(r.table))

        # 完整模式放两份 CSV；差量模式只放版本有变、本次实际导出的 CSV
        zip_buf = io.BytesIO()
        with zipfile.ZipFile(zip_buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for result in results:
                if result.exported and result.csv_buffer is not None:
                    zf.writestr(result.csv_name, result.csv_buffer.getvalue())
        zip_buf.seek(0)

        reused_files = [r.csv_name for r in results if r.skipped]

        # 所有工作连接（含重试）都已绑定并用完快照，此刻才允许快照释放
        holder.execute("COMMIT")
    except BaseException:
        # 任何异常（含 BatchNotFound/ExportError/打包错误）都回滚持有事务，
        # 避免把仍带打开事务的连接还给连接池。
        try:
            holder.execute("ROLLBACK")
        except psycopg.Error:
            pass
        raise
    finally:
        pool.putconn(holder)

    return ExportOutcome(
        zip_buffer=zip_buf,
        snapshot_id=snapshot_id,
        results=results,
        versions=dict(current_versions),
        export_mode=export_mode,
        reused_files=reused_files,
    )


def list_batches(pool: ConnectionPool) -> list[dict[str, object]]:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT w.batch_no,
                   count(DISTINCT w.id)              AS work_order_count,
                   count(DISTINCT i.id)              AS inspection_count,
                   min(w.created_at)                 AS first_created_at
            FROM work_orders w
            LEFT JOIN inspection_records i ON i.batch_no = w.batch_no
            GROUP BY w.batch_no
            ORDER BY w.batch_no
            """
        )
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def backup_filename(batch_no: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"backup_{batch_no}_{stamp}.zip"
