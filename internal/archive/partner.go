package archive

import (
	"context"
	"errors"
	"time"
)

var (
	ErrPartnerDenied   = errors.New("repository is read-only for this identity")
	ErrPartnerInactive = errors.New("invalid or inactive partner credential")
	ErrNameTaken       = errors.New("name already taken")
	ErrPartnerAbsent   = errors.New("partner or credential not found")
	ErrSourceAbsent    = errors.New("source version not found")
)

// Partner 的 ID 标识仓库所有者，TokenID 仅用于复核当前请求的凭据。
type Partner struct {
	ID      string
	TokenID string
}

type PartnerToken struct {
	ID        string     `json:"tokenId"`
	ExpiresAt time.Time  `json:"expiresAt"`
	RevokedAt *time.Time `json:"revokedAt,omitempty"`
}

type PartnerStatus struct {
	Disabled bool           `json:"disabled"`
	Tokens   []PartnerToken `json:"tokens"`
}

type ImportResult struct {
	RepoID        string `json:"repoId"`
	CommitID      string `json:"commitId"`
	SourceVersion string `json:"sourceVersion"`
}

type partnerKey struct{}

func WithPartner(ctx context.Context, p Partner) context.Context {
	return context.WithValue(ctx, partnerKey{}, p)
}
func PartnerFromContext(ctx context.Context) (Partner, bool) {
	p, ok := ctx.Value(partnerKey{}).(Partner)
	return p, ok
}
