-- 每个上游请求等待限速放行的耗时，用于计算 waitGate 的 p95。
-- 旧行保持为空，报表按未采集处理，不做回填。
ALTER TABLE sync.request_attempts
    ADD COLUMN gate_wait_ms bigint CHECK (gate_wait_ms >= 0);
