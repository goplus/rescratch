ALTER TABLE sync.collection_run_results
    ADD COLUMN stage_stats jsonb,
    ADD COLUMN retry_since timestamptz;

CREATE FUNCTION sync.merge_stage_stats(previous jsonb, delta jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
    SELECT jsonb_object_agg(key, jsonb_build_object(
        'samples', samples, 'totalMs', total_ms, 'maxMs', max_ms))
    FROM (
        SELECT key, sum((value->>'samples')::bigint) samples,
               sum((value->>'totalMs')::bigint) total_ms,
               max((value->>'maxMs')::bigint) max_ms
        FROM (SELECT * FROM jsonb_each(previous)
              UNION ALL SELECT * FROM jsonb_each(delta)) entries
        GROUP BY key
    ) merged
$$;
