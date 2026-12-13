package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/goplus/rescratch/internal/archive"
)

func (s *Snapshots) CreatePartner(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `INSERT INTO mirror.partners(partner_id) VALUES($1) ON CONFLICT DO NOTHING`, id)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return archive.ErrNameTaken
	}
	return nil
}

func (s *Snapshots) DisablePartner(ctx context.Context, id string) error {
	return s.updatePartner(ctx, `UPDATE mirror.partners SET disabled=true WHERE partner_id=$1`, id)
}

func (s *Snapshots) IssueToken(ctx context.Context, id, token string, digest []byte, expires time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var self bool
	err = tx.QueryRowContext(ctx, `SELECT recovery_digest IS NOT NULL FROM mirror.partners WHERE partner_id=$1 AND NOT disabled FOR UPDATE`, id).Scan(&self)
	if errors.Is(err, sql.ErrNoRows) {
		return archive.ErrPartnerAbsent
	}
	if err != nil {
		return err
	}
	if self {
		// 仅在达到上限时淘汰失效记录，保留最近的轮换历史。
		var count int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM mirror.partner_tokens WHERE partner_id=$1`, id).Scan(&count); err != nil {
			return err
		}
		if count >= 32 {
			res, err := tx.ExecContext(ctx, `DELETE FROM mirror.partner_tokens WHERE token_id=(SELECT token_id FROM mirror.partner_tokens WHERE partner_id=$1 AND (revoked_at IS NOT NULL OR expires_at<=now()) ORDER BY expires_at LIMIT 1 FOR UPDATE)`, id)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil {
				return err
			} else if n == 0 {
				return archive.ErrQuota
			}
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO mirror.partner_tokens(partner_id,token_id,digest,expires_at) VALUES($1,$2,$3,$4)`, id, token, digest, expires); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Snapshots) RevokeToken(ctx context.Context, id, token string) error {
	return s.updatePartner(ctx, `UPDATE mirror.partner_tokens SET revoked_at=coalesce(revoked_at,now()) WHERE partner_id=$1 AND token_id=$2`, id, token)
}

func (s *Snapshots) updatePartner(ctx context.Context, query string, args ...any) error {
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return archive.ErrPartnerAbsent
	}
	return err
}

func (s *Snapshots) PartnerStatus(ctx context.Context, id string) (archive.PartnerStatus, error) {
	status := archive.PartnerStatus{Tokens: []archive.PartnerToken{}}
	rows, err := s.db.QueryContext(ctx, `SELECT disabled,token_id,expires_at,revoked_at FROM mirror.partners LEFT JOIN mirror.partner_tokens USING(partner_id) WHERE partner_id=$1 ORDER BY token_id`, id)
	if err != nil {
		return status, err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		found = true
		var token *string
		var expires, revoked *time.Time
		if err := rows.Scan(&status.Disabled, &token, &expires, &revoked); err != nil {
			return status, err
		}
		if token != nil {
			status.Tokens = append(status.Tokens, archive.PartnerToken{ID: *token, ExpiresAt: *expires, RevokedAt: revoked})
		}
	}
	if !found && rows.Err() == nil {
		return status, archive.ErrPartnerAbsent
	}
	return status, rows.Err()
}

func (s *Snapshots) AuthenticatePartner(ctx context.Context, digest []byte) (archive.Partner, error) {
	var p archive.Partner
	err := s.db.QueryRowContext(ctx, `SELECT partner_id,token_id,recovery_digest IS NOT NULL FROM mirror.partner_tokens JOIN mirror.partners USING(partner_id)
 WHERE digest=$1 AND NOT disabled AND revoked_at IS NULL AND expires_at>now()`, digest).Scan(&p.ID, &p.TokenID, &p.SelfService)
	if errors.Is(err, sql.ErrNoRows) {
		return p, archive.ErrPartnerInactive
	}
	if err != nil {
		return p, errors.Join(archive.ErrUnavailable, err)
	}
	return p, nil
}

func (s *Snapshots) CreateOwned(ctx context.Context, p archive.Partner, repo string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = insertOwned(ctx, tx, p, repo); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Snapshots) CheckOwner(ctx context.Context, id, repo string) error {
	var owner string
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(owner_id,'') FROM mirror.repositories WHERE repo_id=$1`, repo).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRepoNotFound
	}
	if err != nil {
		return errors.Join(archive.ErrUnavailable, err)
	}
	if owner != id {
		return archive.ErrPartnerDenied
	}
	return nil
}

// 上传可能耗时很长，登记对象与更新主线之前再次确认凭据仍然有效。
func verifyPartnerWrite(ctx context.Context, tx *sql.Tx, repo string) error {
	p, ok := archive.PartnerFromContext(ctx)
	if !ok {
		return nil
	}
	var owner string
	err := tx.QueryRowContext(ctx, `SELECT r.owner_id FROM mirror.partner_tokens t JOIN mirror.partners p USING(partner_id)
 JOIN mirror.repositories r ON r.repo_id=$3 WHERE t.token_id=$1 AND p.partner_id=$2 AND NOT p.disabled
 AND t.revoked_at IS NULL AND t.expires_at>clock_timestamp() FOR SHARE OF p,t`, p.TokenID, p.ID, repo).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return archive.ErrPartnerInactive
	}
	if err != nil {
		return errors.Join(archive.ErrUnavailable, err)
	}
	if owner != p.ID {
		return archive.ErrPartnerDenied
	}
	return nil
}
