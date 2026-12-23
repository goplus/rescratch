-- Core 持有任务类型基准。旧调度组在显式配置前继续使用原来的进程内策略。
CREATE TABLE scheduler.task_types (
    id text PRIMARY KEY CHECK (id <> ''),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    default_duration_ms bigint CHECK (default_duration_ms > 0),
    default_usage jsonb NOT NULL CHECK (jsonb_typeof(default_usage) = 'object'),
    resource_pool_ids text[] NOT NULL,
    allow_zero_cost boolean NOT NULL
);
ALTER TABLE scheduler.scheduling_groups ADD COLUMN task_type text REFERENCES scheduler.task_types(id);
