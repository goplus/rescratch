-- 两个服务切换账号并验证完成后，由数据库所有者手工执行。
-- 一个语句删除 006 建立的六个兼容视图；仍有其他对象依赖时整体失败。
DROP VIEW IF EXISTS mirror.collection_runs, mirror.collection_run_results, mirror.request_attempts,
    mirror.crawl_state, mirror.sync_commit_plans, mirror.pending_source_retries RESTRICT;
