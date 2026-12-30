-- Ready 是已由 Core 排好顺序、等待 Executor Pull 的短暂状态。
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_status_check;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_status_check CHECK (status IN
    ('queued','ready','leased','running','succeeded','failed','cancelled','expired'));

ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS ready_sequence bigint;
ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS ready_at timestamptz;
CREATE SEQUENCE IF NOT EXISTS scheduler.ready_sequence_seq;
ALTER TABLE scheduler.tasks ALTER COLUMN ready_sequence SET DEFAULT nextval('scheduler.ready_sequence_seq');
CREATE UNIQUE INDEX IF NOT EXISTS tasks_ready_sequence_idx
    ON scheduler.tasks (ready_sequence) WHERE status = 'ready';
CREATE INDEX IF NOT EXISTS tasks_ready_recovery_idx
    ON scheduler.tasks (ready_sequence, id) WHERE status = 'ready';
