-- 归档上传报表（archive 账号执行）。只读。
--
-- sync 账号没有 mirror 权限，service-grants.sql 也会在检测到越权时中止，
-- 所以这一段必须换账号。时间窗取 rate-report.sql 第 1 段的 started_at / finished_at。
--
-- 用法：
--   psql "$ARCHIVE_DSN" -v t0='2026-01-01 00:00:00+00' -v t1='2026-01-01 00:20:00+00' \
--     -f scripts/archive-upload-report.sql

\echo '== 归档上传：时间窗内新增对象与字节 =='
SELECT blob_kind,
       count(*) AS objects,
       round(sum(byte_size) / 1024.0 / 1024.0, 1) AS mb
FROM mirror.blobs
WHERE created_at >= :'t0'::timestamptz
  AND created_at <  :'t1'::timestamptz
GROUP BY 1
ORDER BY mb DESC;
