package archivehttp

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/archive"
)

type PartnerStore interface {
	BrowseRepositories(context.Context, string, string, string) ([]archive.PublicRepository, error)
	BrowseHistory(context.Context, string, string, string) (string, []archive.PublicCommit, error)
	CheckBrowseCommit(context.Context, string, string, string) error
	CreatePartner(context.Context, string) error
	DisablePartner(context.Context, string) error
	RegisterApp(context.Context, archive.AppRegistration) error
	AppDetails(context.Context, string, []byte) (archive.AppDetails, error)
	IssueToken(context.Context, string, string, []byte, time.Time) error
	RevokeToken(context.Context, string, string) error
	PartnerStatus(context.Context, string) (archive.PartnerStatus, error)
	AuthenticatePartner(context.Context, []byte) (archive.Partner, error)
	CheckAppRead(context.Context, string, string, string) error
	CheckOwner(context.Context, string, string) error
	CreateOwned(context.Context, archive.Partner, string) error
	ImportProject(context.Context, archive.Partner, string, int64, string) (archive.ImportResult, bool, error)
}

const partnerPrefix = "/internal/v1/partner/"

func (h *storageHTTP) registerPartnerAdmin(mux *http.ServeMux, admin string) {
	const manage = "/internal/v1/admin/partners/{partner}"
	access := NewAccess(map[string]string{"admin": admin}, nil, nil)
	for _, pattern := range []string{"PUT " + manage, "GET " + manage, "DELETE " + manage, "POST " + manage + "/tokens", "DELETE " + manage + "/tokens/{token}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if access.Authenticate(w, r) == "" {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
			defer cancel()
			id := r.PathValue("partner")
			if !archive.ValidIdentifier(id) || len(id) > 128 {
				writeErr(w, archive.ErrInvalidArgument)
				return
			}
			err := h.managePartner(w, r.WithContext(ctx), id)
			slog.Info("partner administration", "action", r.Pattern, "partner", id, "success", err == nil, "requestId", w.Header().Get("X-Request-ID"))
			if err != nil {
				writeErr(w, err)
			}
		})
	}
}

func (h *storageHTTP) registerPartners(mux *http.ServeMux) {
	const repo = partnerPrefix + "repos/{repoId}"
	mux.HandleFunc("PUT "+repo, h.partner(repoCreate, h.createOwned))
	mux.HandleFunc("POST "+repo+"/objects/check", h.partner(repoWrite, h.check))
	mux.HandleFunc("PUT "+repo+"/objects/{sha256}", h.partner(repoWrite, h.upload))
	mux.HandleFunc("GET "+repo+"/refs/heads/main", h.partner(repoRead, h.head))
	mux.HandleFunc("PUT "+repo+"/operations/{operationId}", h.partner(repoWrite, h.commit))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/files", h.partner(repoRead, h.files))
	mux.HandleFunc("GET "+repo+"/commits/{commitId}/file", h.partner(repoRead, h.file))
	mux.HandleFunc("PUT "+partnerPrefix+"imports/{requestId}", h.partner(repoCreate, h.importProject))
}

func (h *storageHTTP) managePartner(w http.ResponseWriter, r *http.Request, id string) error {
	ctx := r.Context()
	store := h.partners
	switch r.Method {
	case "GET":
		status, err := store.PartnerStatus(ctx, id)
		if err != nil {
			return err
		}
		WriteJSON(w, 200, status)
	case "PUT":
		if err := store.CreatePartner(ctx, id); err != nil {
			return err
		}
		w.WriteHeader(201)
	case "DELETE":
		var err error
		if token := r.PathValue("token"); token != "" {
			if _, err := uuid.Parse(token); err != nil {
				return archive.ErrInvalidArgument
			}
			err = store.RevokeToken(ctx, id, token)
		} else {
			err = store.DisablePartner(ctx, id)
		}
		if err != nil {
			return err
		}
		w.WriteHeader(204)
	case "POST":
		w.Header().Set("Cache-Control", "no-store")
		var body struct {
			ExpiresAt time.Time `json:"expiresAt"`
		}
		if !ReadJSON(w, r, &body) || !body.ExpiresAt.After(time.Now()) {
			return archive.ErrInvalidArgument
		}
		secret, digest := newPartnerSecret()
		token := uuid.NewString()
		if err := store.IssueToken(ctx, id, token, digest, body.ExpiresAt); err != nil {
			return err
		}
		WriteJSON(w, 201, map[string]string{"tokenId": token, "token": secret})
	}
	return nil
}

// 第三方只通过已提交文件读取内容，不开放原始对象和内部发布接口。
func (h *storageHTTP) partner(mode repositoryMode, endpoint repositoryEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", uuid.NewString())
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") || token == "" {
			writeErr(w, archive.ErrPartnerInactive)
			return
		}
		digest := sha256.Sum256([]byte(token))
		ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
		defer cancel()
		p, err := h.partners.AuthenticatePartner(ctx, digest[:])
		if err != nil {
			writeErr(w, err)
			return
		}
		if p.SelfService && !h.selfService {
			writeErr(w, archive.ErrPartnerInactive)
			return
		}
		if p.SelfService && r.PathValue("sha256") != "" && r.ContentLength > 50<<20 {
			writeErr(w, archive.ErrQuota)
			return
		}
		repo := r.PathValue("repoId")
		if r.PathValue("requestId") == "" && !archive.ValidIdentifier(repo) {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		// 对象检查可能登记复用关系，和上传、提交一样需要先检查归属。
		if mode == repoWrite {
			err = h.partners.CheckOwner(ctx, p.ID, repo)
		} else if mode == repoRead && p.SelfService {
			err = h.partners.CheckAppRead(ctx, p.ID, repo, r.PathValue("commitId"))
		}
		if err == nil {
			if r.PathValue("sha256") == "" && r.PathValue("commitId") == "" {
				r = r.WithContext(ctx)
			}
			r = r.WithContext(archive.WithPartner(r.Context(), p))
			err = endpoint(w, r, repo, p.ID)
		}
		slog.Info("partner repository", "action", r.Pattern, "partner", p.ID, "repo", repo, "success", err == nil, "requestId", w.Header().Get("X-Request-ID"))
		if err != nil {
			writeErr(w, err)
		}
	}
}

func (h *storageHTTP) createOwned(w http.ResponseWriter, r *http.Request, repo, id string) error {
	if r.ContentLength != 0 || len(repo) > 128 {
		return archive.ErrInvalidArgument
	}
	if strings.HasPrefix(repo, archive.ProjectRepoPrefix) {
		return archive.ErrPartnerDenied
	}
	p, _ := archive.PartnerFromContext(r.Context())
	if err := h.partners.CreateOwned(r.Context(), p, repo); err != nil {
		return err
	}
	WriteJSON(w, 201, map[string]string{"repoId": repo})
	return nil
}

func (h *storageHTTP) importProject(w http.ResponseWriter, r *http.Request, _, id string) error {
	key := r.PathValue("requestId")
	var body struct {
		ProjectID int64  `json:"projectId"`
		Version   string `json:"versionId"`
	}
	if !archive.ValidIdentifier(key) || len(key) > 128 || !ReadJSON(w, r, &body) || body.ProjectID <= 0 || (body.Version != "" && !archive.ValidSHA256(body.Version)) {
		return archive.ErrInvalidArgument
	}
	p, _ := archive.PartnerFromContext(r.Context())
	result, created, err := h.partners.ImportProject(r.Context(), p, key, body.ProjectID, body.Version)
	if err != nil {
		return err
	}
	WriteJSON(w, CreatedStatus(created), result)
	return nil
}

func newPartnerSecret() (string, []byte) {
	var raw [32]byte
	rand.Read(raw[:])
	secret := base64.RawURLEncoding.EncodeToString(raw[:])
	digest := sha256.Sum256([]byte(secret))
	return secret, digest[:]
}
