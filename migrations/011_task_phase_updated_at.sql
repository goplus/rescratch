-- 保留每次领取和进入执行阶段的时间，供 Sync 判断任务是否仍有进展。
ALTER TABLE sync.collection_run_results ADD COLUMN phase_updated_at timestamptz;
