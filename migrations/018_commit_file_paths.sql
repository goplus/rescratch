-- Apply in one transaction while writers are stopped. Index the immutable commit's
-- digest for each downloadable source or asset, independently of the current global MD5 record.
CREATE TABLE mirror.commit_file_paths (
    repo_id text NOT NULL,
    commit_id text NOT NULL,
    path text NOT NULL,
    sha256 text NOT NULL,
    size bigint NOT NULL,
    PRIMARY KEY (repo_id, commit_id, path),
    FOREIGN KEY (repo_id, commit_id) REFERENCES mirror.repository_commits ON DELETE CASCADE
);

CREATE FUNCTION mirror.index_commit_file_paths() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        DELETE FROM mirror.commit_file_paths WHERE repo_id = OLD.repo_id AND commit_id = OLD.commit_id;
    END IF;
    INSERT INTO mirror.commit_file_paths (repo_id, commit_id, path, sha256, size)
    SELECT NEW.repo_id, NEW.commit_id, f.path, f.sha256, f.size
    FROM jsonb_to_recordset(NEW.files) AS f(path text, sha256 text, size bigint)
    WHERE f.path IN ('project.json','project.sb2','project.sb','project.bin') OR f.path ~ '^[a-f0-9]{32}[.][a-z0-9]{1,16}$';
    RETURN NULL;
END $$;

CREATE TRIGGER index_commit_file_paths AFTER INSERT OR UPDATE OF files ON mirror.repository_commits
    FOR EACH ROW EXECUTE FUNCTION mirror.index_commit_file_paths();

INSERT INTO mirror.commit_file_paths (repo_id, commit_id, path, sha256, size)
SELECT c.repo_id, c.commit_id, f.path, f.sha256, f.size
FROM mirror.repository_commits c
CROSS JOIN LATERAL jsonb_to_recordset(c.files) AS f(path text, sha256 text, size bigint)
WHERE f.path IN ('project.json','project.sb2','project.sb','project.bin') OR f.path ~ '^[a-f0-9]{32}[.][a-z0-9]{1,16}$';
