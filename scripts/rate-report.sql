-- 采集速率与容量报表。只读，可对任意已完成的轮次执行。
--
-- 用法：
--   psql "$RESCRATCH_SYNC_DATABASE_URL" -v run_id=<uuid> -f scripts/rate-report.sql
--
-- 输出六段：概览、分接口、逐秒（补零）、阶段统计、尝试次数、归档上传。

\echo '== 1. 概览 =='
WITH span AS (
    SELECT min(started_at) AS t0, max(finished_at) AS t1
    FROM sync.collection_run_results
    WHERE run_id = :'run_id'::uuid
), counts AS (
    SELECT count(*) AS reqs, sum(coalesce(response_bytes, 0)) AS bytes
    FROM sync.request_attempts
    WHERE run_id = :'run_id'::uuid
)
SELECT c.reqs AS requests,
       round(extract(epoch FROM (s.t1 - s.t0)))::bigint AS seconds,
       round(c.reqs / nullif(extract(epoch FROM (s.t1 - s.t0)), 0), 2) AS avg_rps,
       round(c.bytes / 1024.0 / 1024.0, 1) AS total_mb,
       round(c.bytes / nullif(c.reqs, 0) / 1024.0, 1) AS kb_per_request
FROM span s, counts c;

\echo '== 2. 分接口：次数、p95、重试、429、字节 =='
SELECT endpoint_kind,
       count(*) AS reqs,
       round(percentile_disc(0.95) WITHIN GROUP (ORDER BY duration_ms)) AS p95_ms,
       count(*) FILTER (WHERE retry_number > 0) AS retried,
       count(*) FILTER (WHERE http_status = 429) AS n429,
       count(*) FILTER (WHERE http_status = 404) AS n404,
       count(*) FILTER (WHERE http_status >= 500) AS n5xx,
       round(sum(coalesce(response_bytes, 0)) / 1024.0 / 1024.0, 1) AS mb
FROM sync.request_attempts
WHERE run_id = :'run_id'::uuid
GROUP BY 1
ORDER BY reqs DESC;

\echo '== 3. 逐秒请求数（含零请求的秒） =='
WITH span AS (
    SELECT date_trunc('second', min(started_at)) AS t0,
           date_trunc('second', max(finished_at)) AS t1
    FROM sync.collection_run_results
    WHERE run_id = :'run_id'::uuid
), per_second AS (
    SELECT date_trunc('second', requested_at) AS sec, count(*) AS reqs
    FROM sync.request_attempts
    WHERE run_id = :'run_id'::uuid
    GROUP BY 1
)
SELECT g.sec, coalesce(p.reqs, 0) AS reqs
FROM span s,
     generate_series(s.t0, s.t1, interval '1 second') AS g(sec)
LEFT JOIN per_second p ON p.sec = g.sec
ORDER BY g.sec;

\echo '== 4. 阶段统计：样本、均值、最长 =='
SELECT key AS stage,
       (value->>'samples')::bigint AS samples,
       (value->>'maxMs')::bigint AS max_ms,
       round((value->>'totalMs')::numeric / nullif((value->>'samples')::bigint, 0), 1) AS avg_ms
FROM sync.collection_run_results r, jsonb_each(r.stage_stats)
WHERE r.run_id = :'run_id'::uuid
ORDER BY stage;

\echo '== 5. 尝试次数分布 =='
SELECT attempt_count, count(*) AS projects
FROM sync.collection_run_results
WHERE run_id = :'run_id'::uuid
GROUP BY 1
ORDER BY 1;

\echo '== 6. 归档上传：本轮新增对象与字节 =='
WITH span AS (
    SELECT min(started_at) AS t0, max(finished_at) AS t1
    FROM sync.collection_run_results
    WHERE run_id = :'run_id'::uuid
)
SELECT b.blob_kind,
       count(*) AS objects,
       round(sum(b.byte_size) / 1024.0 / 1024.0, 1) AS mb
FROM mirror.blobs b, span s
WHERE b.created_at >= s.t0 AND b.created_at <= s.t1
GROUP BY 1
ORDER BY mb DESC;
