-- 完整排序键支持按轮次开始时间与 ID 定位，替换原单列索引。
CREATE INDEX collection_runs_cursor_idx
    ON mirror.collection_runs (started_at DESC, run_id DESC);
DROP INDEX mirror.collection_runs_started_idx;
