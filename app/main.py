import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, Response

from app.backup import (
    BatchNotFoundError,
    ExportError,
    backup_filename,
    export_batch,
    list_batches,
)
from app.db import close_pool, get_pool, init_pool
from app.schemas import BackupRequest, BackupResponse, TableExportInfo
from app.versioning import ensure_version_schema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("backup_api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_pool()
    # 幂等补建 table_versions/触发器并回填存量版本；
    # 沿用旧数据库卷时，重启后运维此前取得的版本号依旧有效。
    ensure_version_schema(get_pool())
    yield
    close_pool()


app = FastAPI(
    title="PostgreSQL 批次局部逻辑备份 API",
    version="2.0.0",
    description=(
        "按批次号并行导出工单与检验记录，两张表基于导出开始时的同一快照取数；"
        "单表失败仅重试该表一次（仍读原快照）。请求附上两表旧版本时进入差量模式："
        "ZIP 只放版本有变的表，版本命中的表跳过 COPY 与行数扫描、可沿用旧 CSV，"
        "每次成功响应都返回两表当前版本。"
    ),
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    try:
        with get_pool().connection() as conn:
            conn.execute("SELECT 1")
    except Exception as exc:  # pragma: no cover - 依赖故障路径
        return JSONResponse(
            status_code=503, content={"status": "unhealthy", "detail": str(exc)}
        )
    return {"status": "ok"}


@app.get("/api/v1/batches", summary="列出可导出的批次（含行数）")
def get_batches() -> dict[str, list[dict[str, object]]]:
    return {"batches": list_batches(get_pool())}


@app.post(
    "/api/v1/backups",
    response_model=BackupResponse,
    summary="按批次号导出 ZIP（同快照版本核对，支持差量包）",
    responses={
        200: {"content": {"application/zip": {}}},
        500: {"description": "重试后仍有表导出失败，不返回任何备份文件"},
        404: {"description": "完整模式下批次不存在或无数据"},
    },
)
def create_backup(req: BackupRequest):
    pool = get_pool()

    try:
        outcome = export_batch(pool, req)
    except BatchNotFoundError as exc:
        raise HTTPException(
            status_code=404, detail=f"批次 {exc.batch_no} 不存在或无数据"
        )
    except ExportError as exc:
        # 明确指出失败的表；接口不返回残缺备份
        logger.error("备份失败 batch=%s tables=%s", req.batch_no, exc.tables)
        raise HTTPException(
            status_code=500,
            detail={
                "error": "export_failed",
                "batch_no": req.batch_no,
                "failed_tables": exc.tables,
                "attempts": exc.attempts,
                "message": (
                    f"表 {','.join(exc.tables)} 重试后仍导出失败，"
                    f"本次备份未生成任何文件；最后错误: {exc.last_error}"
                ),
            },
        )

    filename = backup_filename(req.batch_no)
    table_infos = [
        TableExportInfo(
            table=r.table,
            rows=r.rows,
            attempts=r.attempts,
            csv_file=r.csv_name,
            status="reused" if r.skipped else "exported",
            version=r.version,
            previous_version=r.previous_version,
        )
        for r in outcome.results
    ]
    meta = BackupResponse(
        batch_no=req.batch_no,
        snapshot_id=outcome.snapshot_id,
        exported_at=datetime.now(timezone.utc).isoformat(),
        tables=table_infos,
        zip_file=filename,
        export_mode=outcome.export_mode,  # type: ignore[arg-type]
        versions=outcome.versions,
        reused_files=outcome.reused_files,
    )

    # 元数据放响应头（JSON），body 只放 ZIP，避免 multipart
    return Response(
        content=outcome.zip_buffer.getvalue(),
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Backup-Metadata": meta.model_dump_json(),
            "X-Snapshot-Id": outcome.snapshot_id,
        },
    )
