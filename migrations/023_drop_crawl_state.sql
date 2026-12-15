-- 停用旧视图的服务、报表和定时任务后执行。存在外部依赖时拒绝删除。
DROP VIEW IF EXISTS mirror.collection_runs, mirror.collection_run_results, mirror.request_attempts,
    mirror.crawl_state, mirror.sync_commit_plans, mirror.pending_source_retries RESTRICT;

-- 源码复用由 archive 已发布版本决定，不再写入独立水位表。
DROP TABLE sync.crawl_state;
