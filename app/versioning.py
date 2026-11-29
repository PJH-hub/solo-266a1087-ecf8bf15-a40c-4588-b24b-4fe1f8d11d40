"""表版本机制的应用侧幂等迁移与版本读取。

为什么应用启动时还要跑一遍 DDL
------------------------------
docker-entrypoint-initdb.d 只在【空数据卷首次初始化】时执行。沿用已有数据库卷
（或版本机制上线前创建的卷）时，需要服务启动时幂等补建 table_versions 与触发器，
并为存量批次回填初始版本。版本数据持久化在数据库卷内，服务重启后运维上次取得的
版本号依然有效。

版本语义见 db/init/04_table_versions.sql：
  * 任意 SQL 增删改由行级触发器在同一事务内递增（批次, 表）版本，回滚保持原值；
  * 换批次的 UPDATE 同时递增原批次与新批次的对应表版本。
"""
from __future__ import annotations

import logging

from psycopg import sql
from psycopg_pool import ConnectionPool

logger = logging.getLogger("backup_api")

# 受版本管理的业务表；顺序即 ZIP 内父表 -> 子表的顺序
VERSIONED_TABLES: tuple[str, ...] = ("work_orders", "inspection_records")

_DDL_FN = """
CREATE OR REPLACE FUNCTION app_bump_table_version()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_old_batch VARCHAR(40);
    v_new_batch VARCHAR(40);
BEGIN
    IF TG_OP = 'INSERT' THEN
        v_new_batch := NEW.batch_no;
    ELSIF TG_OP = 'DELETE' THEN
        v_old_batch := OLD.batch_no;
    ELSIF TG_OP = 'UPDATE' THEN
        v_old_batch := OLD.batch_no;
        v_new_batch := NEW.batch_no;
    END IF;

    IF v_old_batch IS NOT NULL THEN
        INSERT INTO table_versions (batch_no, table_name, version, updated_at)
        VALUES (v_old_batch, TG_TABLE_NAME, 1, now())
        ON CONFLICT (batch_no, table_name)
        DO UPDATE SET version = table_versions.version + 1,
                      updated_at = now();
    END IF;

    IF v_new_batch IS NOT NULL
       AND (v_old_batch IS NULL OR v_new_batch IS DISTINCT FROM v_old_batch) THEN
        INSERT INTO table_versions (batch_no, table_name, version, updated_at)
        VALUES (v_new_batch, TG_TABLE_NAME, 1, now())
        ON CONFLICT (batch_no, table_name)
        DO UPDATE SET version = table_versions.version + 1,
                      updated_at = now();
    END IF;

    RETURN NULL;
END;
$$;
"""


def ensure_version_schema(pool: ConnectionPool) -> None:
    """幂等建表/触发器，并为存量数据回填版本。

    连接池以 autocommit 模式运行，每个语句各自提交，重复执行无副作用。
    """
    with pool.connection() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS table_versions (
                batch_no   VARCHAR(40) NOT NULL,
                table_name TEXT        NOT NULL,
                version    BIGINT      NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                CONSTRAINT pk_table_versions PRIMARY KEY (batch_no, table_name)
            )
            """
        )
        conn.execute(_DDL_FN)
        conn.execute(
            "REVOKE ALL ON FUNCTION app_bump_table_version() FROM PUBLIC"
        )
        conn.execute(
            "GRANT EXECUTE ON FUNCTION app_bump_table_version() TO backup"
        )

        for table in VERSIONED_TABLES:
            trigger_name = f"trg_{table}_version"
            conn.execute(
                sql.SQL("DROP TRIGGER IF EXISTS {trg} ON {tbl}").format(
                    trg=sql.Identifier(trigger_name),
                    tbl=sql.Identifier(table),
                )
            )
            conn.execute(
                sql.SQL(
                    "CREATE TRIGGER {trg} "
                    "AFTER INSERT OR UPDATE OR DELETE ON {tbl} "
                    "FOR EACH ROW EXECUTE FUNCTION app_bump_table_version()"
                ).format(
                    trg=sql.Identifier(trigger_name),
                    tbl=sql.Identifier(table),
                )
            )

            # 存量批次回填：已有版本行（DO NOTHING）不受影响，
            # 仅为缺失版本的（批次, 表）补一个初始版本。
            conn.execute(
                sql.SQL(
                    """
                    INSERT INTO table_versions (batch_no, table_name, version, updated_at)
                    SELECT DISTINCT batch_no, %s, 1, now()
                    FROM {tbl}
                    ON CONFLICT (batch_no, table_name) DO NOTHING
                    """
                ).format(tbl=sql.Identifier(table)),
                (table,),
            )

        backfilled = conn.execute(
            "SELECT table_name, count(*) FROM table_versions GROUP BY table_name"
        ).fetchall()
    logger.info(
        "表版本机制已就绪 table_versions 行数: %s",
        {name: cnt for name, cnt in backfilled},
    )


def read_table_versions(
    conn, batch_no: str
) -> dict[str, int]:
    """在【调用方给定的连接/事务快照】上读取该批次两张表的版本。

    必须由快照持有事务调用，保证版本核对与后续 COPY 导出读同一个快照：
    快照建立之后提交的写入，既改不了读到的版本，也进不了导出数据。
    没有版本行（该批次该表从未出现过数据）按 0 处理。
    """
    rows = conn.execute(
        """
        SELECT table_name, version
        FROM table_versions
        WHERE batch_no = %s AND table_name = ANY(%s)
        """,
        (batch_no, list(VERSIONED_TABLES)),
    ).fetchall()
    found = {name: int(ver) for name, ver in rows}
    return {table: found.get(table, 0) for table in VERSIONED_TABLES}
