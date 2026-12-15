-- 停止全部旧版 Sync 后执行；等待统计保留在 collection_run_results.stage_stats。
ALTER TABLE sync.request_attempts DROP COLUMN gate_wait_ms;
