ALTER TABLE mirror.partners
    ADD COLUMN app_name text,
    ADD COLUMN recovery_digest bytea UNIQUE CHECK (octet_length(recovery_digest) = 32),
    ADD COLUMN registered_at timestamptz,
    ADD COLUMN used_bytes bigint NOT NULL DEFAULT 0 CHECK (used_bytes >= 0),
    ADD CHECK ((app_name IS NULL) = (recovery_digest IS NULL));
CREATE INDEX partners_registered_at ON mirror.partners(registered_at);
CREATE INDEX repositories_owner ON mirror.repositories(owner_id);
CREATE INDEX partner_tokens_owner ON mirror.partner_tokens(partner_id);

-- 同一应用内，跨仓库和历史版本的相同内容只预留一次额度。
CREATE TABLE mirror.app_objects (
    partner_id text NOT NULL REFERENCES mirror.partners,
    sha256 text NOT NULL,
    PRIMARY KEY (partner_id, sha256)
);
