-- 素材按成员定位，同作品不同文件可在一张任务中分别保存和恢复。
CREATE TABLE sync.dispatch_item_results (
    run_id uuid NOT NULL REFERENCES sync.collection_runs(run_id),
    position integer NOT NULL CHECK(position>0),
    member_key text NOT NULL,
    detail jsonb NOT NULL,
    PRIMARY KEY(run_id,position),
    UNIQUE(run_id,member_key)
);
