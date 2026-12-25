-- 旧 Schedule 已停写、完成对账并由 Scheduler/Executor 接管。
-- 该表的历史记录不迁移到 Executor 或 Archive，保留其他执行历史表。
DO $$
BEGIN
    IF to_regclass('sync.schedule_submissions') IS NULL THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM sync.schedule_submissions
               WHERE status IN ('submitting', 'unknown')) THEN
        RAISE EXCEPTION 'cannot drop sync.schedule_submissions with unresolved submissions';
    END IF;
END $$;

DROP TABLE IF EXISTS sync.schedule_submissions;
