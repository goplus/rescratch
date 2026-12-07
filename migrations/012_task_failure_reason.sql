-- 没有发布计划的归档重试用尽后，保存最后一次故障的类别或 HTTP 状态。
ALTER TABLE sync.collection_run_results ADD COLUMN last_failure_reason text;
