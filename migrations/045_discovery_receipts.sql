-- 只在订阅缺口出现时更新；补查期间继续翻页不会覆盖缺口。
ALTER TABLE discovery.event_cursors ADD COLUMN repair_revision bigint;

-- 旧回执保留原有时间和事件 ID 顺序，新页按订阅顺序读取。
ALTER TABLE discovery.inbox ADD COLUMN page_index integer NOT NULL DEFAULT 0;
CREATE INDEX inbox_pending_page_idx ON discovery.inbox(received_at, page_index, event_id)
    WHERE processed_at IS NULL;
CREATE INDEX inbox_task_idx ON discovery.inbox(task_id);
