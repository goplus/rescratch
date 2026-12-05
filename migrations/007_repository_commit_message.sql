-- 通用仓库 push 可以附带说明；已有快照保留空值。
ALTER TABLE mirror.repository_commits ADD COLUMN message text;
