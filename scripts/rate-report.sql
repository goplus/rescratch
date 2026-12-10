-- 采集速率与容量报表（sync 账号执行）。只读。
--
-- 用法：
--   按 rescratch-sync.yaml 的 database 字段设置 PGHOST、PGPORT、PGDATABASE、PGUSER；
--   将 database.password_env 指定变量的值传给 PGPASSWORD，再执行：
--   psql -X -v run_id=<uuid> -f scripts/rate-report.sql
--
-- 输出五段：概览、分接口、逐秒（补零）、阶段统计（加权）、限速等待与尝试次数。
-- 归档上传字节需要 mirror 权限，sync 账号没有，见 scripts/archive-upload-report.sql。

\echo '== 1. 概览 =='
-- 整轮口径取 collection_runs 的起止时间，包含轮次启动与收尾；
-- 作品跨度（首个作品开始到最后一个作品结束）另列，仅作对照。
WITH run AS (
    SELECT run_id, started_at, finished_at, coalesce(finished_at, now()) AS end_at
    FROM sync.collection_runs
    WHERE run_id = :'run_id'::uuid
), agg AS (
    SELECT count(*) AS reqs, sum(coalesce(response_bytes, 0)) AS bytes
    FROM sync.request_attempts
    WHERE run_id = :'run_id'::uuid
), span AS (
    SELECT min(started_at) AS first_start, max(finished_at) AS last_finish
    FROM sync.collection_run_results
    WHERE run_id = :'run_id'::uuid
)
SELECT r.started_at,
       r.finished_at,
       r.finished_at IS NULL AS still_running,
       round(extract(epoch FROM (r.end_at - r.started_at)))::bigint AS round_seconds,
       a.reqs AS requests,
       round(a.reqs / nullif(extract(epoch FROM (r.end_at - r.started_at)), 0), 2) AS avg_rps,
       round((SELECT extract(epoch FROM (s.last_finish - s.first_start)) FROM span s))::bigint AS project_span_seconds,
       round(a.bytes / 1024.0 / 1024.0, 1) AS total_mb,
       round(a.bytes / nullif(a.reqs, 0) / 1024.0, 1) AS kb_per_request
FROM run r CROSS JOIN agg a;

\echo '== 2. 分接口：次数、p95、重试、错误、字节 =='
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

\echo '== 3. 逐秒请求数（含零请求的秒，只保留与轮次重叠的秒） =='
-- 秒桶按左闭右开计入：桶起点早于轮次结束时刻才保留，
-- 否则轮次恰好整秒结束时会把结束那一秒算成尾部空窗。
WITH span AS (
    SELECT started_at AS t0,
           coalesce(finished_at, now()) AS t1
    FROM sync.collection_runs
    WHERE run_id = :'run_id'::uuid
), per_second AS (
    SELECT date_trunc('second', requested_at) AS sec, count(*) AS reqs
    FROM sync.request_attempts
    WHERE run_id = :'run_id'::uuid
    GROUP BY 1
)
SELECT g.sec, coalesce(p.reqs, 0) AS reqs
FROM span s,
     generate_series(date_trunc('second', s.t0),
                     date_trunc('second', s.t1),
                     interval '1 second') AS g(sec)
LEFT JOIN per_second p ON p.sec = g.sec
WHERE g.sec < s.t1
ORDER BY g.sec;

\echo '== 4. 阶段统计：整轮加权均值 =='
-- stage_stats 按作品聚合，直接平均会低估样本多的作品；
-- 这里按总样本数加权，键与 docs/api/sync.md 一致。
SELECT key AS stage,
       sum((value->>'samples')::bigint) AS samples,
       round(sum((value->>'totalMs')::numeric)
             / nullif(sum((value->>'samples')::bigint), 0), 1) AS weighted_avg_ms,
       max((value->>'maxMs')::bigint) AS max_ms
FROM sync.collection_run_results r, jsonb_each(r.stage_stats)
WHERE r.run_id = :'run_id'::uuid
GROUP BY 1
ORDER BY 1;

\echo '== 5. 限速等待（waitGate）=='
-- 逐请求记录，可直接算分位数。019 之前的轮次该列为空。
SELECT count(gate_wait_ms) AS samples,
       count(*) - count(gate_wait_ms) AS unrecorded,
       round(avg(gate_wait_ms)) AS avg_ms,
       round(percentile_disc(0.50) WITHIN GROUP (ORDER BY gate_wait_ms)) AS p50_ms,
       round(percentile_disc(0.95) WITHIN GROUP (ORDER BY gate_wait_ms)) AS p95_ms,
       max(gate_wait_ms) AS max_ms
FROM sync.request_attempts
WHERE run_id = :'run_id'::uuid;

\echo '== 5b. 限速等待按接口 =='
SELECT endpoint_kind,
       count(gate_wait_ms) AS samples,
       round(avg(gate_wait_ms)) AS avg_ms,
       round(percentile_disc(0.95) WITHIN GROUP (ORDER BY gate_wait_ms)) AS p95_ms,
       max(gate_wait_ms) AS max_ms
FROM sync.request_attempts
WHERE run_id = :'run_id'::uuid AND gate_wait_ms IS NOT NULL
GROUP BY 1
ORDER BY 1;

\echo '== 6. 尝试次数分布 =='
SELECT attempt_count, count(*) AS projects
FROM sync.collection_run_results
WHERE run_id = :'run_id'::uuid
GROUP BY 1
ORDER BY 1;
