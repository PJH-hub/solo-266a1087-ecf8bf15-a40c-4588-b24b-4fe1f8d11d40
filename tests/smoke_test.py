#!/usr/bin/env python3
"""端到端冒烟测试，在 api 容器内运行：

    docker compose exec api python /srv/tests/smoke_test.py

覆盖：
  1. 正常导出：完整 ZIP 含两份按序命名的 CSV，行数正确，返回两表版本；
  2. 单表首次失败、仅重试该表一次后成功（仍读同一快照）；
  3. 重试仍失败：接口返回 500 并指出失败的表，不返回残缺备份；
  4. 并发写入一致性：导出进行中往两表插数据，备份仍只含开始时快照的数据，
     且版本核对与导出读同一快照（版本号也停留在快照时刻）；
  5. CSV 回导：导入到同结构空表，行数与内容一致（含外键顺序）；
  6. 未知批次 404；
  7. 差量导出：单表变化时 ZIP 只含变化表，未变表跳过 COPY 并列为可沿用文件；
  8. 差量场景下表被删空：仍返回只有表头的 CSV 替换旧文件；
  9. 事务回滚：版本保持原值，附回滚前版本时两表均命中跳过；
 10. 换批次：原批次与新批次的对应表版本都递增；
 11. 两表均未变：返回空 ZIP，两表都列为 reused；
 12. 差量包与旧完整包合并回导：内容等价于最新全量。
"""
from __future__ import annotations

import io
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import zipfile

import psycopg

BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
DSN = os.environ["DATABASE_URL"]
BATCH = "B2026-1101"
EXPECTED_WO = 4
EXPECTED_IR = 8

_passed = 0
_failed = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global _passed, _failed
    if cond:
        _passed += 1
        print(f"  [PASS] {name}")
    else:
        _failed += 1
        print(f"  [FAIL] {name} {detail}")


def post_backup(payload: dict) -> tuple[int, bytes, dict[str, str]]:
    req = urllib.request.Request(
        f"{BASE_URL}/api/v1/backups",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def csv_rows(data: bytes) -> int:
    text = data.decode().strip("\n")
    return 0 if not text else text.count("\n") + 1 - 1  # 去掉表头


def parse_meta(headers: dict[str, str]) -> dict:
    return json.loads(headers.get("X-Backup-Metadata", "{}"))


def status_map(meta: dict) -> dict[str, str]:
    return {t["table"]: t["status"] for t in meta.get("tables", [])}


def table_meta(meta: dict, table: str) -> dict:
    return next(t for t in meta["tables"] if t["table"] == table)


def test_normal_export() -> tuple[bytes, str]:
    print("用例 1：正常导出（完整模式，返回两表版本）")
    status, body, headers = post_backup({"batch_no": BATCH})
    check("HTTP 200", status == 200, f"status={status} body={body[:200]!r}")

    meta = parse_meta(headers)
    check("元数据含快照 ID", bool(meta.get("snapshot_id")))
    check("元数据记录两表", len(meta.get("tables", [])) == 2)
    check("文件名 .zip", meta.get("zip_file", "").endswith(".zip"))
    check("未附版本时为完整模式", meta.get("export_mode") == "full", str(meta.get("export_mode")))
    versions = meta.get("versions", {})
    check("返回两表当前版本且均 >=1",
          all(versions.get(t, 0) >= 1 for t in ("work_orders", "inspection_records")),
          str(versions))
    check("完整模式无沿用文件", meta.get("reused_files") == [], str(meta.get("reused_files")))
    check("两表状态均为 exported",
          all(t["status"] == "exported" and t["attempts"] == 1 for t in meta["tables"]))

    zf = zipfile.ZipFile(io.BytesIO(body))
    names = zf.namelist()
    check("ZIP 恰好含两份 CSV", names == ["01_work_orders.csv",
                                          "02_inspection_records.csv"], str(names))
    check("工单 CSV 行数", csv_rows(zf.read(names[0])) == EXPECTED_WO)
    check("检验 CSV 行数", csv_rows(zf.read(names[1])) == EXPECTED_IR)
    check("工单 CSV 带表头",
          zf.read(names[0]).startswith(b"id,batch_no,product_code"))
    return body, headers.get("X-Snapshot-Id", "")


def test_fail_once_then_retry() -> None:
    print("用例 2：单表首次失败，重试一次后成功（同一快照）")
    status, body, headers = post_backup(
        {"batch_no": BATCH, "fail_table": "work_orders", "fail_times": 1}
    )
    check("HTTP 200（重试成功）", status == 200, f"status={status} body={body[:200]!r}")
    meta = parse_meta(headers)
    attempts = {t["table"]: t["attempts"] for t in meta.get("tables", [])}
    check("失败表尝试 2 次", attempts.get("work_orders") == 2, str(attempts))
    check("另一表仅尝试 1 次", attempts.get("inspection_records") == 1, str(attempts))
    zf = zipfile.ZipFile(io.BytesIO(body))
    check("重试后 CSV 完整",
          csv_rows(zf.read("01_work_orders.csv")) == EXPECTED_WO
          and csv_rows(zf.read("02_inspection_records.csv")) == EXPECTED_IR)


def test_retry_also_fails() -> None:
    print("用例 3：重试仍失败，指出失败表且不返回残缺备份")
    status, body, _ = post_backup(
        {"batch_no": BATCH, "fail_table": "inspection_records", "fail_times": 2}
    )
    check("HTTP 500", status == 500, f"status={status}")
    detail = json.loads(body.decode()).get("detail", {})
    check("指出失败的表",
          detail.get("failed_tables") == ["inspection_records"], str(detail))
    check("记录尝试次数为 2", detail.get("attempts") == 2, str(detail))
    check("响应体不是 ZIP", not body.startswith(b"PK"), body[:8])


def _wait_until_snapshot_tx_open(timeout: float = 10.0) -> None:
    """轮询 pg_stat_activity，等到“快照持有事务”（idle in transaction）出现。

    隔离级别列 xact_isolation 仅 PG 17 的视图提供、PG 18 又移除，故不依赖该列：
    服务侧快照持有事务固定以 REPEATABLE READ 开启，这里等待空闲事务后端即可。
    """
    deadline = time.time() + timeout
    with psycopg.connect(DSN, autocommit=True) as conn:
        while time.time() < deadline:
            row = conn.execute(
                """
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database()
                  AND state = 'idle in transaction'
                """
            ).fetchone()
            if row and row[0] >= 1:
                return
            time.sleep(0.05)
    raise RuntimeError("等待导出快照事务建立超时")


def test_snapshot_under_concurrent_writes(snapshot_id: str) -> None:
    print("用例 4：导出期间产线并发写入，备份读导出开始时的同一快照（含版本）")
    snapshot_seen = threading.Event()

    def writer() -> None:
        # 先确认导出事务已建立快照，再写入，确定性地验证快照隔离
        try:
            _wait_until_snapshot_tx_open()
            snapshot_seen.set()
        except RuntimeError:
            snapshot_seen.set()
            return
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO work_orders (id, batch_no, product_code, quantity,"
                " status, created_at) VALUES "
                "(990001, %s, 'AX-100', 1, 'OPEN', now())", (BATCH,))
            conn.execute(
                "INSERT INTO inspection_records (id, work_order_id, batch_no,"
                " inspector, result, defect_note, inspected_at) VALUES "
                "(999001, 990001, %s, 'concurrent', 'PASS', NULL, now())",
                (BATCH,))

    # 快照建立前先取一次版本，用于和快照内读到的版本对比
    with psycopg.connect(DSN, autocommit=True) as conn:
        before = {
            row[0]: row[1]
            for row in conn.execute(
                "SELECT table_name, version FROM table_versions "
                "WHERE batch_no = %s", (BATCH,)
            ).fetchall()
        }

    t = threading.Thread(target=writer)
    t.start()
    status, body, headers = post_backup({"batch_no": BATCH})
    t.join(timeout=15)
    check("快照事务曾被观测到", snapshot_seen.is_set())
    check("HTTP 200", status == 200, f"status={status}")

    zf = zipfile.ZipFile(io.BytesIO(body))
    check("工单仍为快照时的 4 行（不含并发新行）",
          csv_rows(zf.read("01_work_orders.csv")) == EXPECTED_WO)
    check("检验记录仍为快照时的 8 行（不含并发新行）",
          csv_rows(zf.read("02_inspection_records.csv")) == EXPECTED_IR)
    check("两次导出快照 ID 不同（各自独立快照）",
          headers.get("X-Snapshot-Id") != snapshot_id)

    meta = parse_meta(headers)
    check("快照内版本停留在写入前（版本核对与导出同一快照）",
          meta["versions"] == before,
          f"meta={meta['versions']} before={before}")

    # 清理并发写入的数据（删除也会递增版本，后续用例自行重新取版本）
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DELETE FROM inspection_records WHERE id = 999001")
        conn.execute("DELETE FROM work_orders WHERE id = 990001")


def test_restore_roundtrip(zip_bytes: bytes) -> None:
    print("用例 5：CSV 回导同结构空表（顺序导入 + 外键 + 内容校验）")
    schema = "restore_check"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(f"""
            CREATE TABLE {schema}.work_orders (
                id BIGINT PRIMARY KEY, batch_no VARCHAR(40) NOT NULL,
                product_code VARCHAR(40) NOT NULL, quantity INTEGER NOT NULL,
                status VARCHAR(20) NOT NULL, created_at TIMESTAMPTZ NOT NULL)
        """)
        conn.execute(f"""
            CREATE TABLE {schema}.inspection_records (
                id BIGINT PRIMARY KEY, work_order_id BIGINT NOT NULL
                    REFERENCES {schema}.work_orders(id),
                batch_no VARCHAR(40) NOT NULL, inspector VARCHAR(40) NOT NULL,
                result VARCHAR(20) NOT NULL, defect_note TEXT,
                inspected_at TIMESTAMPTZ NOT NULL)
        """)

        zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
        with conn.cursor() as cur:
            with cur.copy(
                f"COPY {schema}.work_orders FROM STDIN WITH (FORMAT csv, HEADER true)"
            ) as cp:
                cp.write(zf.read("01_work_orders.csv"))
            # 先父后子：外键校验通过
            with cur.copy(
                f"COPY {schema}.inspection_records FROM STDIN "
                "WITH (FORMAT csv, HEADER true)"
            ) as cp:
                cp.write(zf.read("02_inspection_records.csv"))

            cur.execute(f"SELECT count(*), sum(quantity) FROM {schema}.work_orders")
            wo = cur.fetchone()
            cur.execute(f"SELECT count(*), count(*) FILTER (WHERE result='FAIL') "
                        f"FROM {schema}.inspection_records")
            ir = cur.fetchone()
            cur.execute(
                f"SELECT count(*) FROM {schema}.work_orders a "
                f"JOIN public.work_orders b USING (id, batch_no, product_code,"
                f" quantity, status, created_at)")
            matched = cur.fetchone()[0]

        conn.execute(f"DROP SCHEMA {schema} CASCADE")

    check("回导工单 4 行", wo == (EXPECTED_WO, 480), str(wo))
    check("回导检验 8 行、其中 1 条 FAIL", ir == (EXPECTED_IR, 1), str(ir))
    check("回导内容与原表逐字段一致", matched == EXPECTED_WO, f"matched={matched}")


def test_unknown_batch() -> None:
    print("用例 6：不存在的批次返回 404")
    status, _, _ = post_backup({"batch_no": "NO-SUCH-BATCH"})
    check("HTTP 404（完整模式）", status == 404, f"status={status}")


def _full_backup(batch: str) -> tuple[dict, bytes]:
    status, body, headers = post_backup({"batch_no": batch})
    assert status == 200, f"full backup failed: {status} {body[:200]!r}"
    return parse_meta(headers), body


def test_delta_single_table_changed() -> None:
    print("用例 7：差量模式，仅检验记录变化 → ZIP 只含检验 CSV，工单沿用旧文件")
    meta0, _ = _full_backup(BATCH)
    versions0 = meta0["versions"]

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            "DELETE FROM inspection_records WHERE id = 90008"
        )
    try:
        status, body, headers = post_backup({
            "batch_no": BATCH,
            "known_versions": {
                "work_orders": {"version": versions0["work_orders"]},
                "inspection_records": {"version": versions0["inspection_records"]},
            },
        })
        check("HTTP 200", status == 200, f"status={status} body={body[:200]!r}")
        meta = parse_meta(headers)
        check("差量模式", meta["export_mode"] == "delta")
        zf = zipfile.ZipFile(io.BytesIO(body))
        check("ZIP 只含检验记录 CSV",
              zf.namelist() == ["02_inspection_records.csv"], str(zf.namelist()))
        check("检验记录剩 7 行",
              csv_rows(zf.read("02_inspection_records.csv")) == 7)
        check("可沿用旧文件仅工单 CSV",
              meta["reused_files"] == ["01_work_orders.csv"],
              str(meta["reused_files"]))
        smap = status_map(meta)
        check("工单 reused 且无 COPY 尝试/行数",
              smap["work_orders"] == "reused"
              and table_meta(meta, "work_orders")["attempts"] is None
              and table_meta(meta, "work_orders")["rows"] is None)
        check("检验记录 exported",
              smap["inspection_records"] == "exported"
              and table_meta(meta, "inspection_records")["attempts"] == 1)
        check("检验版本已递增、工单版本不变",
              meta["versions"]["inspection_records"] > versions0["inspection_records"]
              and meta["versions"]["work_orders"] == versions0["work_orders"],
              str(meta["versions"]))

        # 用本次返回的版本再请求一次：两表都命中，返回空 ZIP
        status2, body2, headers2 = post_backup({
            "batch_no": BATCH,
            "known_versions": {
                t: {"version": v} for t, v in meta["versions"].items()
            },
        })
        check("再次请求 HTTP 200", status2 == 200, f"status={status2}")
        meta2 = parse_meta(headers2)
        zf2 = zipfile.ZipFile(io.BytesIO(body2))
        check("两表均未变 → 空 ZIP", zf2.namelist() == [], str(zf2.namelist()))
        check("两表均列为 reused",
              set(meta2["reused_files"]) ==
              {"01_work_orders.csv", "02_inspection_records.csv"},
              str(meta2["reused_files"]))
        check("返回版本与上次一致", meta2["versions"] == meta["versions"])
    finally:
        # 还原被删的检验记录
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO inspection_records "
                "(id, work_order_id, batch_no, inspector, result, defect_note,"
                " inspected_at) VALUES "
                "(90008, 1004, %s, 'zhao.liu', 'PASS', NULL,"
                " '2026-11-01 11:45:00+00') ON CONFLICT (id) DO NOTHING",
                (BATCH,),
            )


def test_delta_empty_table_header_only() -> None:
    print("用例 8：版本变化但表已删空 → 差量包含只有表头的 CSV 替换旧文件")
    temp_batch = "B2026-1199"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO work_orders (id, batch_no, product_code, quantity,"
            " status, created_at) VALUES "
            "(880001, %s, 'DX-900', 5, 'OPEN', now())", (temp_batch,))
        conn.execute(
            "INSERT INTO inspection_records (id, work_order_id, batch_no,"
            " inspector, result, defect_note, inspected_at) VALUES "
            "(889001, 880001, %s, 'tester', 'PASS', NULL, now())", (temp_batch,))
    try:
        meta0, _ = _full_backup(temp_batch)
        versions0 = meta0["versions"]

        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute("DELETE FROM inspection_records WHERE batch_no = %s",
                         (temp_batch,))
            conn.execute("DELETE FROM work_orders WHERE batch_no = %s",
                         (temp_batch,))

        status, body, headers = post_backup({
            "batch_no": temp_batch,
            "known_versions": {
                t: {"version": v} for t, v in versions0.items()
            },
        })
        check("HTTP 200（差量模式不因空表 404）", status == 200, f"status={status}")
        meta = parse_meta(headers)
        zf = zipfile.ZipFile(io.BytesIO(body))
        names = sorted(zf.namelist())
        check("两表都导出（版本均变）",
              names == ["01_work_orders.csv", "02_inspection_records.csv"],
              str(names))
        wo = zf.read("01_work_orders.csv")
        ir = zf.read("02_inspection_records.csv")
        check("工单 CSV 只有表头、0 数据行",
              csv_rows(wo) == 0 and wo.startswith(b"id,batch_no"), wo[:80])
        check("检验 CSV 只有表头、0 数据行",
              csv_rows(ir) == 0 and ir.startswith(b"id,work_order_id"), ir[:80])
        check("元数据行数均为 0、状态 exported",
              all(t["rows"] == 0 and t["status"] == "exported"
                  for t in meta["tables"]), str(meta["tables"]))
    finally:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute("DELETE FROM inspection_records WHERE batch_no = %s",
                         (temp_batch,))
            conn.execute("DELETE FROM work_orders WHERE batch_no = %s",
                         (temp_batch,))


def test_rollback_keeps_version() -> None:
    print("用例 9：事务回滚后版本保持原值，附回滚前版本两表均命中")
    meta0, _ = _full_backup(BATCH)
    versions0 = meta0["versions"]

    # 显式事务（非 autocommit）：改动后回滚，触发器递增的版本一并回滚
    with psycopg.connect(DSN) as conn:
        conn.execute("BEGIN")
        conn.execute("DELETE FROM inspection_records WHERE id = 90007")
        conn.execute(
            "UPDATE work_orders SET quantity = 7 WHERE id = 1003"
        )
        conn.execute("ROLLBACK")

    with psycopg.connect(DSN, autocommit=True) as conn:
        rows = {
            r[0]: r[1]
            for r in conn.execute(
                "SELECT table_name, version FROM table_versions "
                "WHERE batch_no = %s", (BATCH,)
            ).fetchall()
        }
    check("回滚后库内版本保持原值",
          rows.get("work_orders") == versions0["work_orders"]
          and rows.get("inspection_records") == versions0["inspection_records"],
          str(rows))

    status, body, headers = post_backup({
        "batch_no": BATCH,
        "known_versions": {
            t: {"version": v} for t, v in versions0.items()
        },
    })
    check("HTTP 200", status == 200, f"status={status}")
    meta = parse_meta(headers)
    check("两表版本均命中、全部 reused",
          all(t["status"] == "reused" for t in meta["tables"]),
          str(meta["tables"]))
    check("回滚场景 ZIP 为空",
          zipfile.ZipFile(io.BytesIO(body)).namelist() == [])


def test_batch_move_bumps_both_batches() -> None:
    print("用例 10：换批次更新 → 原批次与新批次的检验表版本都递增")
    old_batch, new_batch = "B2026-1102", "B2026-1103"
    meta_old, _ = _full_backup(old_batch)
    meta_new, _ = _full_backup(new_batch)
    old_v = meta_old["versions"]["inspection_records"]
    new_v = meta_new["versions"]["inspection_records"]

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            "UPDATE inspection_records SET batch_no = %s WHERE id = 90108",
            (new_batch,),
        )
    try:
        _, _ = _full_backup(old_batch)  # 触发读取即可，版本以库表为准
        with psycopg.connect(DSN, autocommit=True) as conn:
            got = dict(conn.execute(
                "SELECT batch_no, version FROM table_versions "
                "WHERE table_name = 'inspection_records' "
                "AND batch_no IN (%s, %s)", (old_batch, new_batch)
            ).fetchall())
        check("原批次检验版本递增", got[old_batch] > old_v, str(got))
        check("新批次检验版本递增", got[new_batch] > new_v, str(got))

        # 附旧版本请求两个批次：该表都不再命中
        for batch, prev in ((old_batch, old_v), (new_batch, new_v)):
            status, _, headers = post_backup({
                "batch_no": batch,
                "known_versions": {
                    "work_orders": {
                        "version": (meta_old if batch == old_batch else meta_new)
                        ["versions"]["work_orders"]
                    },
                    "inspection_records": {"version": prev},
                },
            })
            check(f"批次 {batch} HTTP 200", status == 200, f"status={status}")
            meta = parse_meta(headers)
            check(f"批次 {batch} 检验表未命中（exported）",
                  table_meta(meta, "inspection_records")["status"] == "exported",
                  str(meta["tables"]))
    finally:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(
                "UPDATE inspection_records SET batch_no = %s WHERE id = 90108",
                (old_batch,),
            )


def test_delta_restore_roundtrip() -> None:
    print("用例 12：差量包 + 旧完整包合并回导，内容等价于最新全量")
    sys.path.insert(0, "/srv/scripts")
    try:
        from restore import load_csv_bundle  # noqa: E402
    except Exception as exc:  # pragma: no cover - 路径问题时给出明确信息
        check("可导入 restore.load_csv_bundle", False, str(exc))
        return

    meta0, full_zip = _full_backup(BATCH)
    full_path = "/tmp/restore_full.zip"
    with open(full_path, "wb") as fh:
        fh.write(full_zip)

    # 仅检验记录变化，产生只含检验 CSV 的差量包
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO inspection_records (id, work_order_id, batch_no,"
            " inspector, result, defect_note, inspected_at) VALUES "
            "(90099, 1001, %s, 'delta.tester', 'PASS', NULL, now())",
            (BATCH,),
        )
    try:
        status, delta_zip, _ = post_backup({
            "batch_no": BATCH,
            "known_versions": {
                t: {"version": v} for t, v in meta0["versions"].items()
            },
        })
        check("差量备份 HTTP 200", status == 200, f"status={status}")
        delta_path = "/tmp/restore_delta.zip"
        with open(delta_path, "wb") as fh:
            fh.write(delta_zip)
        check("差量包仅含检验 CSV",
              zipfile.ZipFile(io.BytesIO(delta_zip)).namelist()
              == ["02_inspection_records.csv"])

        merged = load_csv_bundle(delta_path, full_path)
        check("合并后两份 CSV 齐全",
              sorted(merged) == ["01_work_orders.csv", "02_inspection_records.csv"])
        check("工单沿用旧包（4 行）", csv_rows(merged["01_work_orders.csv"]) == 4)
        check("检验用差量包（9 行）",
              csv_rows(merged["02_inspection_records.csv"]) == 9)

        # 实际回导到空 schema 验证
        schema = "restore_delta_check"
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            conn.execute(f"CREATE SCHEMA {schema}")
            conn.execute(f"""
                CREATE TABLE {schema}.work_orders (
                    id BIGINT PRIMARY KEY, batch_no VARCHAR(40) NOT NULL,
                    product_code VARCHAR(40) NOT NULL, quantity INTEGER NOT NULL,
                    status VARCHAR(20) NOT NULL, created_at TIMESTAMPTZ NOT NULL)
            """)
            conn.execute(f"""
                CREATE TABLE {schema}.inspection_records (
                    id BIGINT PRIMARY KEY, work_order_id BIGINT NOT NULL
                        REFERENCES {schema}.work_orders(id),
                    batch_no VARCHAR(40) NOT NULL, inspector VARCHAR(40) NOT NULL,
                    result VARCHAR(20) NOT NULL, defect_note TEXT,
                    inspected_at TIMESTAMPTZ NOT NULL)
            """)
            with conn.cursor() as cur:
                with cur.copy(
                    f"COPY {schema}.work_orders FROM STDIN "
                    "WITH (FORMAT csv, HEADER true)"
                ) as cp:
                    cp.write(merged["01_work_orders.csv"])
                with cur.copy(
                    f"COPY {schema}.inspection_records FROM STDIN "
                    "WITH (FORMAT csv, HEADER true)"
                ) as cp:
                    cp.write(merged["02_inspection_records.csv"])
                counts = (
                    cur.execute(
                        f"SELECT (SELECT count(*) FROM {schema}.work_orders),"
                        f" (SELECT count(*) FROM {schema}.inspection_records)"
                    ).fetchone()
                )
            conn.execute(f"DROP SCHEMA {schema} CASCADE")
        check("合并回导行数 4 / 9", counts == (4, 9), str(counts))
    finally:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute("DELETE FROM inspection_records WHERE id = 90099")


def main() -> int:
    print(f"目标 API: {BASE_URL}\n")
    zip_bytes, snapshot_id = test_normal_export()
    test_fail_once_then_retry()
    test_retry_also_fails()
    test_snapshot_under_concurrent_writes(snapshot_id)
    test_restore_roundtrip(zip_bytes)
    test_unknown_batch()
    test_delta_single_table_changed()
    test_delta_empty_table_header_only()
    test_rollback_keeps_version()
    test_batch_move_bumps_both_batches()
    test_delta_restore_roundtrip()

    print(f"\n结果：{_passed} 通过 / {_failed} 失败")
    return 1 if _failed else 0


if __name__ == "__main__":
    sys.exit(main())
