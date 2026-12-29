-- 仅保存上传意图，凭证按需签发。不同任务和执行器可继续同一份内容。
CREATE TABLE mirror.direct_uploads (
    upload_id uuid PRIMARY KEY,
    caller text NOT NULL,
    repo_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('source','asset')),
    sha256 text NOT NULL,
    md5 text NOT NULL,
    byte_size bigint NOT NULL CHECK (byte_size > 0),
    expires_at timestamptz NOT NULL,
    completed_at timestamptz,
    retired boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX direct_uploads_active ON mirror.direct_uploads
    (caller,repo_id,kind,sha256,md5,byte_size) WHERE NOT retired;
CREATE INDEX direct_uploads_expiry ON mirror.direct_uploads(expires_at);
