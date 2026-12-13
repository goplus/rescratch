package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/goplus/rescratch/internal/archive"
)

func (s *Snapshots) RegisterApp(ctx context.Context, a archive.AppRegistration) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// 所有实例共用注册窗口，限制匿名身份的创建速度。
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(25,1)`); err != nil {
		return err
	}
	// 来源仅用于滚动窗口，后续注册时清除过期记录。
	if _, err = tx.ExecContext(ctx, `UPDATE mirror.partners SET registration_peer=NULL WHERE registration_peer IS NOT NULL AND registered_at<=statement_timestamp()-interval '1 minute'`); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO mirror.partners(partner_id,app_name,recovery_digest,registered_at,registration_peer)
 SELECT $1,$2,$3,clock_timestamp(),$4::inet FROM mirror.app_budget WHERE singleton
 AND (SELECT count(*) FROM mirror.partners WHERE registration_peer=$4::inet)<peer_per_minute
 AND (SELECT count(*) FROM mirror.partners WHERE registered_at IS NOT NULL)<max_apps
 AND (SELECT count(*) FROM mirror.partners WHERE registered_at>statement_timestamp()-interval '1 minute')<60`, a.ID, a.Name, a.RecoveryDigest, a.Peer)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return archive.ErrQuota
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO mirror.partner_tokens(partner_id,token_id,digest,expires_at) VALUES($1,$2,$3,$4)`, a.ID, a.TokenID, a.TokenDigest, a.ExpiresAt); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Snapshots) AppDetails(ctx context.Context, id string, digest []byte) (archive.AppDetails, error) {
	a := archive.AppDetails{Repositories: []string{}, ByteLimit: archive.AppByteLimit, RepoLimit: archive.AppRepoLimit}
	err := s.db.QueryRowContext(ctx, `SELECT app_name,used_bytes FROM mirror.partners WHERE partner_id=$1 AND recovery_digest=$2 AND NOT disabled`, id, digest).Scan(&a.Name, &a.UsedBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return a, archive.ErrPartnerInactive
	}
	if err != nil {
		return a, err
	}
	status, err := s.PartnerStatus(ctx, id)
	if err != nil {
		return a, err
	}
	a.Tokens = status.Tokens
	rows, err := s.db.QueryContext(ctx, `SELECT repo_id FROM mirror.repositories WHERE owner_id=$1 ORDER BY repo_id`, id)
	if err != nil {
		return a, err
	}
	defer rows.Close()
	for rows.Next() {
		var repo string
		if err = rows.Scan(&repo); err != nil {
			return a, err
		}
		a.Repositories = append(a.Repositories, repo)
	}
	return a, rows.Err()
}

func insertOwned(ctx context.Context, tx *sql.Tx, p archive.Partner, repo string) error {
	var limited bool
	err := tx.QueryRowContext(ctx, `SELECT recovery_digest IS NOT NULL FROM mirror.partners p JOIN mirror.partner_tokens t USING(partner_id)
 WHERE partner_id=$1 AND token_id=$2 AND NOT disabled AND revoked_at IS NULL AND expires_at>clock_timestamp() FOR UPDATE OF p FOR SHARE OF t`, p.ID, p.TokenID).Scan(&limited)
	if errors.Is(err, sql.ErrNoRows) {
		return archive.ErrPartnerInactive
	}
	if err != nil {
		return err
	}
	if limited {
		var count int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM mirror.repositories WHERE owner_id=$1`, p.ID).Scan(&count); err != nil {
			return err
		}
		if count >= archive.AppRepoLimit {
			return archive.ErrQuota
		}
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO mirror.repositories(repo_id,owner_id,is_public) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, repo, p.ID, limited)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return archive.ErrNameTaken
	}
	return nil
}

// 上传在写入对象存储前预留额度，导入在创建副本的事务内按实际引用计费。
func reserveAppBytes(ctx context.Context, tx *sql.Tx, p archive.Partner, repo, digest string, size int64) error {
	if !p.SelfService {
		return nil
	}
	var added int64
	if digest != "" {
		res, err := tx.ExecContext(ctx, `INSERT INTO mirror.app_objects(partner_id,sha256) VALUES($1,$2) ON CONFLICT DO NOTHING`, p.ID, digest)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		added = n * size
	} else {
		err := tx.QueryRowContext(ctx, `WITH added AS (INSERT INTO mirror.app_objects(partner_id,sha256)
 SELECT $1,sha256 FROM mirror.repository_objects WHERE repo_id=$2 ORDER BY sha256 ON CONFLICT DO NOTHING RETURNING sha256)
 SELECT coalesce(sum(b.byte_size),0) FROM added JOIN mirror.repository_objects o USING(sha256) JOIN mirror.blobs b USING(blob_id) WHERE o.repo_id=$2`, p.ID, repo).Scan(&added)
		if err != nil {
			return err
		}
	}
	if added == 0 {
		return nil
	}
	res, err := tx.ExecContext(ctx, `UPDATE mirror.partners SET used_bytes=used_bytes+$2 WHERE partner_id=$1 AND used_bytes+$2<=$3`, p.ID, added, archive.AppByteLimit)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return archive.ErrQuota
	}
	// 同一事务内扣减全站额度，超限时应用计费和去重记录一起回滚。
	res, err = tx.ExecContext(ctx, `UPDATE mirror.app_budget SET used_bytes=used_bytes+$1 WHERE singleton AND $1<=max_bytes-used_bytes`, added)
	if err != nil {
		return err
	}
	n, err = res.RowsAffected()
	if err == nil && n == 0 {
		return archive.ErrQuota
	}
	return err
}
