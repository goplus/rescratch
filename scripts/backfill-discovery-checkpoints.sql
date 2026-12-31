-- 由迁移账号在独立事务内运行。停止旧进程，先用 ROLLBACK 预演。
LOCK TABLE discovery.scan_ranges, discovery.targets, discovery.submissions,
    discovery.inbox, discovery.pending_ids, discovery.project_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM discovery.scan_ranges WHERE revision <> 0 OR checkpoint_ready)
        OR EXISTS (SELECT FROM discovery.project_state) THEN
        RAISE EXCEPTION 'checkpoint migration already started';
    END IF;
    IF EXISTS (SELECT FROM discovery.submissions WHERE applied_at IS NULL)
        OR EXISTS (SELECT FROM discovery.inbox WHERE processed_at IS NULL OR conflicting)
        OR EXISTS (SELECT FROM discovery.pending_ids WHERE claimed_by IS NOT NULL) THEN
        RAISE EXCEPTION 'resolve outstanding submissions, receipts or claims first';
    END IF;
    IF EXISTS (SELECT FROM discovery.targets WHERE task_type IN
        ('scratch.project.archive.v1','scratch.asset.collect.v2') AND status <> 'done') THEN
        RAISE EXCEPTION 'reconcile outstanding archive and repair targets first';
    END IF;
END $$;

-- 已遍历的上半段单独安排复扫，保留原区间编号供旧提交引用。
CREATE TEMP TABLE scanned_parts ON COMMIT DROP AS
    SELECT range_id, next_id+1 AS lo, high_id AS hi FROM discovery.scan_ranges
    WHERE next_id BETWEEN low_id AND high_id-1;
UPDATE discovery.scan_ranges s SET high_id=s.next_id FROM scanned_parts p WHERE p.range_id=s.range_id;
INSERT INTO discovery.scan_ranges(low_id,high_id,next_id)
    SELECT lo,hi,lo-1 FROM scanned_parts;

INSERT INTO discovery.project_state(project_id,mode,phase,interval_level,next_check_at)
SELECT project_id,'refresh',
    CASE WHEN status='blocked' OR recovery_ref IS NOT NULL THEN 'review' ELSE 'waiting' END,
    coalesce(heat,1),coalesce(next_check_at,now())
FROM discovery.targets
WHERE task_type='scratch.project.metadata.v1' AND status<>'done';

-- 旧缺口保留各自到期时间，第一次确认不可访问后再交给统一复扫。
INSERT INTO discovery.project_state(project_id,mode,phase,next_check_at)
SELECT id,'rescan',CASE WHEN reason='rejected' THEN 'review' ELSE 'retry' END,coalesce(next_check_at,now())
FROM discovery.pending_ids p CROSS JOIN LATERAL unnest(p.members) r
CROSS JOIN LATERAL generate_series(lower(r),upper(r)-1) id
ON CONFLICT (project_id) DO UPDATE SET phase='review';

DO $$
BEGIN
    IF EXISTS (SELECT FROM discovery.targets t WHERE task_type='scratch.project.metadata.v1'
        AND status<>'done' AND NOT EXISTS (SELECT FROM discovery.project_state p WHERE p.project_id=t.project_id))
        OR EXISTS (SELECT FROM discovery.project_state p WHERE NOT EXISTS
            (SELECT FROM discovery.scan_ranges s WHERE int8range(s.low_id,s.high_id,'[]') @> p.project_id)) THEN
        RAISE EXCEPTION 'project plan or scan range missing';
    END IF;
END $$;
UPDATE discovery.scan_ranges SET checkpoint_ready=true;
SELECT mode,phase,count(*) FROM discovery.project_state GROUP BY mode,phase;
