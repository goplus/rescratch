ALTER TABLE mirror.project_attribute_history
    ADD COLUMN thumbnail_observation_id bigint REFERENCES mirror.observations;

-- 沿用旧版可识别的验证依据，后续单独记录，不覆盖区间来源。
UPDATE mirror.project_attribute_history a
SET thumbnail_observation_id = o.observation_id
FROM mirror.observations o
WHERE o.observation_id = a.source_observation_id
  AND a.valid_to IS NULL AND a.thumbnail_blob_id IS NOT NULL
  AND o.result = 'ok' AND o.error_code IS DISTINCT FROM 'THUMBNAIL_UNAVAILABLE';
