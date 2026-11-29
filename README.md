# 批次级 PostgreSQL 局部逻辑备份 API

面向演练库场景：运维填入**批次号**，服务并行导出该批次的**工单**（`work_orders`）
与**检验记录**（`inspection_records`），打包为 ZIP（内含两份可按顺序导入同结构空表的
CSV）。导出期间产线照常写入，两张表始终基于**导出开始时的同一快照**取数。

支持**按（批次, 表）版本的差量备份**：反复备份同一故障批次时只有变化过的表进入 ZIP，
未变表直接沿用旧 CSV；运维用旧包补齐差量包后仍按原格式（两份同名 CSV、先父后子）回导。

## 一、一致性与重试机制

```
                 ┌─────────────────────────────────────────────┐
                 │ 快照持有连接（REPEATABLE READ）              │
                 │ BEGIN → pg_export_snapshot() → 快照保持打开  │
                 └───────────────┬─────────────────────────────┘
                                 │ 同一 snapshot_id
              ┌──────────────────┴───────────────────┐
              ▼                                       ▼
   工作连接 A（线程1）                        工作连接 B（线程2）
   REPEATABLE READ                           REPEATABLE READ
   SET TRANSACTION SNAPSHOT '<id>'           SET TRANSACTION SNAPSHOT '<id>'
   COPY work_orders → CSV                    COPY inspection_records → CSV
```

1. **同一快照**：快照持有事务调用 `pg_export_snapshot()` 得到快照 ID，两张表的工作
   连接都用 `SET TRANSACTION SNAPSHOT` 绑定它，因此看到的是导出开始时刻的同一数据版本；
   导出期间产线的新写入不会进入备份。
2. **并行导出**：两张表在两个线程、两个独立连接上同时 COPY。
3. **单表失败只重试该表一次**：重试是新连接、新事务，但重新绑定**同一个仍被持有的
   快照**，所以重试读到的数据版本与首次完全一致；另一张表已成功的结果不受影响。
4. **不返回残缺备份**：任一表重试后仍失败 → 接口返回 500 并指出失败的表，不生成 ZIP；
   只有两张表都成功才打包返回。
5. ZIP 内文件按导入顺序命名：`01_work_orders.csv`（父表）→
   `02_inspection_records.csv`（子表，含外键）。

## 二、表版本与差量备份

版本回答的问题是“这个批次的这张表，自上次备份后变过没有”。版本按**批次 + 表名**
两个维度区分，存放在数据库卷内的 `table_versions` 表中：

| 机制 | 行为 |
| --- | --- |
| 版本维护 | 两张业务表上的行级 AFTER 触发器：任意会话直接用 SQL 做 INSERT/UPDATE/DELETE，都在**同一事务**内递增对应（批次, 表）版本；事务回滚则版本一并回滚、保持原值 |
| 换批次 | `UPDATE` 改动 `batch_no` 时，**原批次与新批次**对应表的版本各递增一次；一条语句影响多批次时逐行覆盖 |
| 版本核对 | 在快照持有事务内读取 `table_versions`，与后续 COPY 严格读**同一个快照**：快照建立后提交的写入既改不了读到的版本，也进不了备份 |
| 命中跳过 | 客户端附上的旧版本与当前版本相等时，该表**跳过 COPY 和行数扫描**，响应标记 `reused` 并把旧 CSV 文件名列入 `reused_files` |
| 删空替换 | 版本变化但表已删空时，仍导出**只有表头**的 CSV（0 数据行）放进差量包，回导时替换旧文件 |
| 持久化 | 版本是普通业务数据，随命名卷 `pgdata` 持久化；服务重启（不重建数据库卷）后运维此前取得的版本号依旧有效 |
| 旧卷升级 | 服务启动时幂等建表/建触发器并为存量批次回填初始版本，因此在版本机制上线前创建的数据库卷也可直接沿用 |

请求与响应规则：

* 请求**不附** `known_versions` → 完整模式（`export_mode="full"`），ZIP 含两份 CSV；
* 请求**附上**两表旧版本 → 差量模式（`export_mode="delta"`），ZIP 只放版本有变的表
  （同名 CSV，直接替换旧文件）；两表都未变时返回**空 ZIP**；
* 每次成功响应都在元数据 `versions` 中返回本次快照里的两表当前版本，作为下一次请求的
  `known_versions`；`reused_files` 列出本次未包含、可沿用的旧 CSV 文件名；
* 只附其中一张表的版本也是合法的部分差量：未附版本的表照常导出。

## 三、目录结构

```
.
├── app/                    # FastAPI 应用
│   ├── main.py             # 路由：/health、/api/v1/batches、/api/v1/backups
│   ├── backup.py           # 快照、版本核对、并行导出、单表重试、ZIP 打包
│   ├── versioning.py       # table_versions/触发器幂等迁移与同快照版本读取
│   ├── db.py               # psycopg3 连接池
│   ├── schemas.py          # 请求/响应模型（含 known_versions、versions、reused_files）
│   └── config.py
├── db/init/                # 容器首次启动自动执行（按文件名排序）
│   ├── 01_schema.sql       # 两张表 + 索引 + 外键
│   ├── 02_fault_injection.sql  # app_maybe_fail() 故障注入函数
│   ├── 03_seed.sql         # 三个批次的示例数据
│   └── 04_table_versions.sql   # table_versions 与版本递增触发器
├── scripts/restore.py      # ZIP（完整包/差量包）回导同结构空表
├── tests/smoke_test.py     # 容器内端到端冒烟测试（含差量、回滚、换批次用例）
├── tests/persistence_restart_test.py  # 重启后版本持久化验证
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 四、快速开始

```bash
docker compose up -d --build
docker compose logs -f api          # 看到“数据库连接池已初始化”即就绪
curl -s http://localhost:8000/health
curl -s http://localhost:8000/api/v1/batches | python3 -m json.tool
```

内置三个示例批次：`B2026-1101`、`B2026-1102`、`B2026-1103`，每批 4 张工单、
8 条检验记录。

### 正常导出

```bash
curl -sS -OJ \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101"}' \
  http://localhost:8000/api/v1/backups
unzip -l backup_B2026-1101_*.zip
#  01_work_orders.csv
#  02_inspection_records.csv
```

元数据（快照 ID、各表行数、尝试次数、ZIP 内文件名、两表当前版本）在响应头
`X-Backup-Metadata`（JSON）和 `X-Snapshot-Id` 中。

### 差量备份（只导版本有变的表）

第一次先取完整备份，从元数据 `versions` 里记下两表版本；之后每次备份把它作为
`known_versions` 附上即可。下面演示“只改了检验记录”的情形：

```bash
# 1) 完整备份，拿到两表版本
curl -sS -D /tmp/h1 -o /tmp/full.zip \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101"}' \
  http://localhost:8000/api/v1/backups
grep -i x-backup-metadata /tmp/h1
# "versions":{"work_orders":1,"inspection_records":1}, "reused_files":[], "export_mode":"full"

# 2) 产线只动了检验记录（工单表无写入，其版本不变）
#    附上两表旧版本 -> ZIP 内只有检验记录 CSV，工单 CSV 可沿用旧包
curl -sS -D /tmp/h2 -o /tmp/delta.zip \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101",
       "known_versions":{"work_orders":{"version":1},
                         "inspection_records":{"version":1}}}' \
  http://localhost:8000/api/v1/backups
unzip -l /tmp/delta.zip
#  02_inspection_records.csv        （仅变化表）
# 元数据：
#   "export_mode":"delta"
#   "reused_files":["01_work_orders.csv"]
#   "versions":{"work_orders":1,"inspection_records":2}   # 本次两表当前版本
# 两表都没变时 ZIP 为空，reused_files 列出两份旧 CSV。
```

差量包的回导需要用 `--with-prev` 指向上一版（完整）ZIP，缺失的 CSV 自动从旧包沿用、
同名文件以差量包为准，合并出与完整包等价的两份 CSV 后再回导：

```bash
docker compose exec api python /srv/scripts/restore.py \
  /path/to/delta.zip --with-prev /path/to/full.zip \
  --dsn postgresql://backup:backup@db:5432/plant \
  --target-schema restore_b2026_1101
```

### 验证重启后版本仍可用

版本持久化在数据库卷 `pgdata` 中，重启 API（不删卷）后旧版本号依旧有效：

```bash
docker compose exec api python /srv/tests/persistence_restart_test.py
# 按提示执行 docker compose restart api，再把输出的版本 JSON 传回 after 步骤
```

### 模拟单表导出中途失败

故障在结果集第 4 行由数据库函数 `app_maybe_fail()` 抛错（真实的 COPY 中断）。
函数只认事务本地 GUC `app.fail_table`：置位即抛错、未置位直接放行；GUC 用
`SET LOCAL` 设置，事务回滚后自动失效，不影响其他会话和业务写入。
“第几次尝试注入”由 API 层按尝试序号控制：

| 请求体 | 行为 |
| --- | --- |
| `{"batch_no":"B2026-1101","fail_table":"work_orders"}` | 工单首次失败，**重试一次成功**（重试事务不再置位 GUC），返回 ZIP；检验记录不受影响只跑 1 次 |
| `{"batch_no":"B2026-1101","fail_table":"work_orders","fail_times":1}` | 同上（`fail_times` 默认 1） |
| `{"batch_no":"B2026-1101","fail_table":"inspection_records","fail_times":2}` | 检验记录首次和重试都置位 GUC、均失败 → **500，指出失败表，不返回任何备份** |

```bash
# 首次失败、重试成功
curl -sS -D - -o /tmp/ok.zip \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101","fail_table":"work_orders"}' \
  http://localhost:8000/api/v1/backups | grep -i x-backup-metadata

# 重试仍失败（HTTP 500，响应体说明失败的表）
curl -sS \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101","fail_table":"inspection_records","fail_times":2}' \
  http://localhost:8000/api/v1/backups
```

## 五、API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查（含数据库连通性） |
| GET | `/api/v1/batches` | 列出可导出批次及行数 |
| POST | `/api/v1/backups` | 导出 ZIP（不附版本为完整包，附版本为差量包） |

`POST /api/v1/backups` 请求体：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `batch_no` | string | 是 | 批次号 |
| `fail_table` | `work_orders` \| `inspection_records` | 否 | 模拟中途失败的表 |
| `fail_times` | 1 \| 2 | 否 | 每次尝试注入的失败次数（默认 1；2 表示重试也失败） |
| `known_versions` | `{表名: {"version": int}}` | 否 | 上次备份元数据中的两表版本；缺省/为空走完整模式，附上走差量模式，可只附单表 |

成功返回 `application/zip`，元数据 JSON 位于响应头 `X-Backup-Metadata`：

```json
{
  "batch_no": "B2026-1101",
  "snapshot_id": "0000000D-00000005-1",
  "export_mode": "delta",
  "zip_file": "backup_B2026-1101_20261129T210224Z.zip",
  "versions": {"work_orders": 1, "inspection_records": 2},
  "reused_files": ["01_work_orders.csv"],
  "tables": [
    {"table": "work_orders", "rows": null, "attempts": null,
     "csv_file": "01_work_orders.csv", "status": "reused",
     "version": 1, "previous_version": 1},
    {"table": "inspection_records", "rows": 8, "attempts": 1,
     "csv_file": "02_inspection_records.csv", "status": "exported",
     "version": 2, "previous_version": 1}
  ]
}
```

* `status="reused"` 的表版本命中、未发起 COPY，因此 `rows`/`attempts` 为 `null`，
  其文件名出现在 `reused_files`，不在 ZIP 内；
* 完整模式下批次两表皆空返回 404；差量模式下即使批次被删空也返回 200，
  以只有表头的 CSV 替换旧文件；
* 重试后仍失败返回 500：

```json
{
  "detail": {
    "error": "export_failed",
    "batch_no": "B2026-1101",
    "failed_tables": ["inspection_records"],
    "attempts": 2,
    "message": "表 inspection_records 重试后仍导出失败，本次备份未生成任何文件；最后错误: ..."
  }
}
```

## 六、回导（恢复到同结构空表）

ZIP 内两份 CSV 已按外键依赖排序，先父后子。完整包直接回导：

```bash
docker compose exec api python /srv/scripts/restore.py \
  /path/to/backup_B2026-1101_xxx.zip \
  --dsn postgresql://backup:backup@db:5432/plant \
  --target-schema restore_b2026_1101
# 目标表非空时加 --truncate
```

差量包用 `--with-prev` 与上一版完整 ZIP 合并（同名以差量包为准，缺失文件沿用旧包）：

```bash
docker compose exec api python /srv/scripts/restore.py \
  /path/to/delta.zip --with-prev /path/to/full.zip \
  --dsn postgresql://backup:backup@db:5432/plant \
  --target-schema restore_b2026_1101
```

脚本会在目标 schema 下创建与演练库同结构的空表，并依次 `COPY ... WITH (HEADER true)`。

## 七、端到端冒烟测试

```bash
docker compose exec api python /srv/tests/smoke_test.py
```

覆盖：完整导出与 ZIP 结构、单表失败重试成功、重试仍失败不返回残缺备份、
**导出期间并发写入仍读开始时快照（含版本号停留在快照时刻）**、CSV 回导空表的内容
一致性、未知批次 404、**单表变化差量包/两表未变空 ZIP/删空仅表头 CSV/事务回滚版本
不变/换批次双侧版本递增/差量包合并回导**。重启持久化见
`tests/persistence_restart_test.py`。

## 八、设计说明与边界

- 备份为**按批次的局部逻辑备份**：仅含 `batch_no` 匹配的行，不是整库 dump。
- 快照隔离级别为 `REPEATABLE READ`；PostgreSQL 中 `pg_export_snapshot` 与
  `SET TRANSACTION SNAPSHOT` 要求同一数据库内的普通会话，本服务的连接池满足该条件。
  版本核对与 COPY 共用快照持有事务的同一个快照，保证“按版本决定导不导”和
  “实际导出的数据”严格一致。
- 版本由数据库触发器维护而非应用层维护，因此绕过 API 直接用 SQL 增删改同样会在
  同一事务更新版本，回滚自动保持原值；版本号只用于相等比较，不保证全局连续。
- 单批次数据量在内存中缓冲后打包 ZIP，适合工单/检验记录这类批次级数据；
  超大批处理可在此基础上改为临时文件或流式 ZIP。
- 故障注入函数仅用于演练，靠 `SET LOCAL` 生效，正常请求（不带 `fail_table`）
  不会置位 GUC、函数直接放行，对生产写入零影响；重试是否注入由 API 按尝试
  序号控制，因此“重试一次成功”与“重试仍失败”两种演练都能稳定复现。
- `TRUNCATE` 不触发行级触发器（其触发器需单独声明）；演练库按行增删改维护版本，
  如需支持整表清空场景可再补 TRUNCATE 触发器。
