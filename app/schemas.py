from typing import Literal

from pydantic import BaseModel, Field, model_validator

TableName = Literal["work_orders", "inspection_records"]

# 差量导出模式标识
ExportMode = Literal["full", "delta"]


class TableVersion(BaseModel):
    """客户端附上的某张表上次备份时取得的版本。"""

    version: int = Field(..., ge=1, description="上次成功备份返回的该表版本号（>=1）")


class BackupRequest(BaseModel):
    batch_no: str = Field(..., min_length=1, max_length=40,
                          description="要导出的批次号")
    fail_table: TableName | None = Field(
        default=None,
        description="模拟导出中途失败的表名（仅用于演练）",
    )
    fail_times: int | None = Field(
        default=None,
        ge=1,
        le=2,
        description="失败表每次尝试注入的失败次数：1=首次失败、重试成功；2=重试也失败",
    )
    known_versions: dict[TableName, TableVersion] | None = Field(
        default=None,
        description=(
            "上次备份返回的两表版本。为空或缺省时导出完整 ZIP；"
            "附上后 ZIP 只包含版本发生变化的表，未变表可沿用旧 CSV。"
        ),
    )

    @model_validator(mode="after")
    def _check_fail_params(self) -> "BackupRequest":
        if self.fail_times is not None and self.fail_table is None:
            raise ValueError("fail_times 必须与 fail_table 一起使用")
        if self.fail_table is not None and self.fail_times is None:
            self.fail_times = 1
        return self

    def known_version_map(self) -> dict[str, int] | None:
        """把 known_versions 拍平成 {表名: 版本号}；未附版本返回 None（完整导出）。"""
        if not self.known_versions:
            return None
        return {table: tv.version for table, tv in self.known_versions.items()}


class TableExportInfo(BaseModel):
    table: TableName
    rows: int | None = Field(
        default=None,
        description="导出的数据行数（不含表头）；版本命中被跳过时为 null",
    )
    attempts: int | None = Field(
        default=None,
        description="COPY 尝试次数；版本命中被跳过、未发起 COPY 时为 null",
    )
    csv_file: str
    status: Literal["exported", "reused"] = Field(
        description="exported=本次新导出（ZIP 内含该文件）；reused=版本未变，沿用旧文件"
    )
    version: int = Field(description="本次快照中该（批次, 表）的当前版本号")
    previous_version: int | None = Field(
        default=None, description="请求中附上的旧版本号；未附时为 null"
    )


class BackupResponse(BaseModel):
    batch_no: str
    snapshot_id: str
    exported_at: str
    tables: list[TableExportInfo]
    zip_file: str
    export_mode: ExportMode = Field(
        description="full=完整 ZIP（未附版本）；delta=差量 ZIP（只含版本变化的表）"
    )
    versions: dict[str, int] = Field(
        description="本次快照中两表的当前版本，可作为下一次请求的 known_versions"
    )
    reused_files: list[str] = Field(
        default_factory=list,
        description="版本命中、本次 ZIP 未包含、可直接沿用的旧 CSV 文件名"
    )
