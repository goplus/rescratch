-- 任务级失败后的到期重领时间。为空表示可以立即领取。
ALTER TABLE sync.collection_run_results ADD COLUMN retry_after timestamptz;
