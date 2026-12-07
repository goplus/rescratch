-- 启动参数替换已记录的 Worker 数时保留被替换的值，便于核对本轮实际生效的并发。
ALTER TABLE sync.collection_runs ADD COLUMN worker_count_previous integer CHECK (worker_count_previous > 0);
