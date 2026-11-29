-- 04_table_versions.sql：表版本机制（按 批次 + 表 区分版本）
--
-- 用途：POST /api/v1/backups 的差量导出依据。运维附上一次备份拿到的两表版本，
-- 服务只导出版本发生变化的表；版本未变的表直接沿用旧 CSV。
--
-- 版本维护规则（由行级触发器保证，不依赖应用写入路径）：
--   * 任意会话直接用 SQL 做 INSERT/UPDATE/DELETE，都在【同一事务】内递增版本，
--     事务回滚则版本随之一并回滚、保持原值；
--   * UPDATE 改动 batch_no（换批次）时，原批次与新批次对应表的版本各递增一次；
--   * 一条语句影响多个批次时，行级触发器逐行处理，覆盖所有受影响批次；
--   * 版本在 03_seed.sql 之后建立，种子数据写入时即生成初始版本。
CREATE TABLE IF NOT EXISTS table_versions (
    batch_no   VARCHAR(40) NOT NULL,
    table_name TEXT        NOT NULL,
    version    BIGINT      NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_table_versions PRIMARY KEY (batch_no, table_name)
);

-- 通用触发器函数：靠 TG_TABLE_NAME 区分挂在哪张表上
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

    -- 原批次版本递增（DELETE，或换批次的 UPDATE 的旧侧）
    IF v_old_batch IS NOT NULL THEN
        INSERT INTO table_versions (batch_no, table_name, version, updated_at)
        VALUES (v_old_batch, TG_TABLE_NAME, 1, now())
        ON CONFLICT (batch_no, table_name)
        DO UPDATE SET version = table_versions.version + 1,
                      updated_at = now();
    END IF;

    -- 新批次版本递增（INSERT，或换批次的 UPDATE 的新侧）；
    -- 同批次 UPDATE 时新旧批次相同，只递增一次，不要重复加。
    IF v_new_batch IS NOT NULL
       AND (v_old_batch IS NULL OR v_new_batch IS DISTINCT FROM v_old_batch) THEN
        INSERT INTO table_versions (batch_no, table_name, version, updated_at)
        VALUES (v_new_batch, TG_TABLE_NAME, 1, now())
        ON CONFLICT (batch_no, table_name)
        DO UPDATE SET version = table_versions.version + 1,
                      updated_at = now();
    END IF;

    RETURN NULL;  -- AFTER 行级触发器，返回值被忽略
END;
$$;

REVOKE ALL ON FUNCTION app_bump_table_version() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION app_bump_table_version() TO backup;

DROP TRIGGER IF EXISTS trg_work_orders_version ON work_orders;
CREATE TRIGGER trg_work_orders_version
    AFTER INSERT OR UPDATE OR DELETE ON work_orders
    FOR EACH ROW
    EXECUTE FUNCTION app_bump_table_version();

DROP TRIGGER IF EXISTS trg_inspection_records_version ON inspection_records;
CREATE TRIGGER trg_inspection_records_version
    AFTER INSERT OR UPDATE OR DELETE ON inspection_records
    FOR EACH ROW
    EXECUTE FUNCTION app_bump_table_version();
