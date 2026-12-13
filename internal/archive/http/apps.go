package archivehttp

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/netip"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/archive"
)

const appLifetime = 30 * 24 * time.Hour

func (h *storageHTTP) registerApps(mux *http.ServeMux) {
	const apps = partnerPrefix + "apps"
	for _, pattern := range []string{"POST " + apps, "GET " + apps + "/{app}", "POST " + apps + "/{app}/tokens", "DELETE " + apps + "/{app}/tokens/{token}"} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Request-ID", uuid.NewString())
			w.Header().Set("X-Content-Type-Options", "nosniff")
			ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
			defer cancel()
			if err := h.app(w, r.WithContext(ctx)); err != nil {
				writeErr(w, err)
			}
		})
	}
}

func (h *storageHTTP) app(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	id := r.PathValue("app")
	if id == "" {
		var body struct {
			Name string `json:"name"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, 2048)
		if !ReadJSON(w, r, &body) {
			return archive.ErrInvalidArgument
		}
		name := strings.TrimSpace(body.Name)
		if name == "" || utf8.RuneCountInString(name) > 80 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return archive.ErrInvalidArgument
		}
		// 只信任直接连接地址。代理部署由入口按真实来源另行限速。
		peer, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil {
			return archive.ErrInvalidArgument
		}
		secret, tokenDigest := newPartnerSecret()
		key, recoveryDigest := newPartnerSecret()
		a := archive.AppRegistration{Peer: peer.Addr().Unmap().WithZone("").String(), ID: "app_" + uuid.NewString(), Name: name, TokenID: uuid.NewString(), RecoveryDigest: recoveryDigest, TokenDigest: tokenDigest, ExpiresAt: time.Now().UTC().Add(appLifetime)}
		if err := h.partners.RegisterApp(ctx, a); err != nil {
			return err
		}
		WriteJSON(w, 201, map[string]any{"appId": a.ID, "recoveryKey": key, "token": secret, "tokenId": a.TokenID, "expiresAt": a.ExpiresAt})
		return nil
	}
	// 恢复密钥只用于应用管理，不能用日常仓库凭据换取管理权。
	details, err := h.managedApp(r)
	if err != nil {
		return err
	}
	switch r.Method {

	case "GET":
		WriteJSON(w, 200, details)
	case "POST":
		secret, hash := newPartnerSecret()
		token := uuid.NewString()
		expires := time.Now().UTC().Add(appLifetime)
		if err := h.partners.IssueToken(ctx, id, token, hash, expires); err != nil {
			return err
		}
		WriteJSON(w, 201, map[string]any{"token": secret, "tokenId": token, "expiresAt": expires})
	case "DELETE":
		return h.managePartner(w, r, id)
	}
	return nil
}

func (h *storageHTTP) managedApp(r *http.Request) (archive.AppDetails, error) {
	id := r.PathValue("app")
	scheme, key, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || len(key) != 43 || !archive.ValidIdentifier(id) || len(id) > 128 {
		return archive.AppDetails{}, archive.ErrPartnerInactive
	}
	digest := sha256.Sum256([]byte(key))
	return h.partners.AppDetails(r.Context(), id, digest[:])
}
