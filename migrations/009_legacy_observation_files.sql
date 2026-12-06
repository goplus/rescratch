-- 将旧采集结果中已经确认的缺件复制到作品观察，保留未记录的空值。
UPDATE mirror.observations AS o
SET files_complete = coalesce(o.files_complete, r.status = 'complete'),
    missing_assets = coalesce(o.missing_assets, r.missing_assets)
FROM sync.collection_run_results AS r
WHERE o.publisher_id IS NULL
  AND o.result = 'ok'
  AND r.run_id = o.run_id AND r.project_id = o.project_id
  AND (r.observation_id IS NULL OR r.observation_id = o.observation_id)
  AND r.status IN ('complete', 'partial')
  AND (o.files_complete IS NULL OR o.missing_assets IS NULL);
