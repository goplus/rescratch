-- 素材按成员定位，同作品不同文件可在一张任务中分别保存和恢复。
CREATE TABLE IF NOT EXISTS sync.dispatch_item_results (
    run_id uuid NOT NULL REFERENCES sync.collection_runs(run_id),
    position integer NOT NULL CHECK(position>0),
    member_key text NOT NULL,
    detail jsonb NOT NULL,
    PRIMARY KEY(run_id,position),
    UNIQUE(run_id,member_key)
);

-- 仅有待确认成员的失败尝试保存缺口，成功成员仍复用原始明细。
CREATE TABLE IF NOT EXISTS sync.dispatch_pending_results (
    run_id uuid PRIMARY KEY REFERENCES sync.collection_runs(run_id),
    source_id uuid NOT NULL REFERENCES sync.collection_runs(run_id),
    gaps jsonb NOT NULL
);
