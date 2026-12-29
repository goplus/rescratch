-- 同一任务在读取前多次变化只需刷新一次。并发提交用版本号比较删除，不按序号水位跳过晚提交的事务。
-- 此表仅用于运行中的缓存失效，数据库崩溃时连接和缓存一并失效，启动总是从持久化事实重建。
CREATE UNLOGGED TABLE discovery.estimate_changes (
    task_id text PRIMARY KEY,
    revision bigint NOT NULL DEFAULT 1
);

CREATE FUNCTION discovery.mark_estimate_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO discovery.estimate_changes AS c(task_id) VALUES (NEW.task_id)
    ON CONFLICT (task_id) DO UPDATE SET revision = c.revision + 1;
    RETURN NULL;
END $$;

CREATE TRIGGER estimate_receipt AFTER INSERT OR UPDATE OF processed_at, facts ON discovery.inbox
    FOR EACH ROW EXECUTE FUNCTION discovery.mark_estimate_change();
CREATE TRIGGER estimate_replaced AFTER UPDATE OF outcome ON discovery.submissions
    FOR EACH ROW WHEN (NEW.task_id IS NOT NULL AND NEW.outcome = 'superseded')
    EXECUTE FUNCTION discovery.mark_estimate_change();

CREATE INDEX estimate_inbox_task_idx ON discovery.inbox(task_id) WHERE result_at IS NOT NULL;
