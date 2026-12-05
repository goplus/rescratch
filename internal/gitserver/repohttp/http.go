// Package repohttp 为仓库和作品目录的 HTTP 接口提供认证、仓库授权和 JSON 响应。
package repohttp

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"io"
	"maps"
	"mime"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

type Access struct {
	digests      map[string][sha256.Size]byte
	repositories map[string]bool
	deny         func(*http.Request, string) string
}

// NewAccess 接收已校验的令牌与仓库清单。路由需要额外权限时，deny 返回拒绝原因。
func NewAccess(credentials map[string]string, repos []string, deny func(*http.Request, string) string) *Access {
	a := &Access{digests: make(map[string][sha256.Size]byte, len(credentials)), repositories: make(map[string]bool, len(repos)), deny: deny}
	for identity, token := range credentials {
		a.digests[identity] = sha256.Sum256([]byte(token))
	}
	for _, repo := range repos {
		a.repositories[repo] = true
	}
	return a
}

// Authenticate 在校验令牌前设置请求编号，拒绝请求时也能按编号追踪。
func (a *Access) Authenticate(w http.ResponseWriter, r *http.Request) string {
	w.Header().Set("X-Request-ID", uuid.NewString())
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	digest := sha256.Sum256([]byte(token))
	var caller string
	for identity, want := range a.digests {
		if subtle.ConstantTimeCompare(want[:], digest[:]) == 1 {
			caller = identity
		}
	}
	if !strings.EqualFold(scheme, "Bearer") || caller == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
		Error(w, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid service credentials", nil)
		return ""
	}
	return caller
}

func (a *Access) Allow(w http.ResponseWriter, r *http.Request, repo, caller string) bool {
	if !a.repositories[repo] {
		Error(w, http.StatusForbidden, "PERMISSION_DENIED", "repository access denied", nil)
		return false
	}
	if a.deny != nil {
		if reason := a.deny(r, caller); reason != "" {
			Error(w, http.StatusForbidden, "PERMISSION_DENIED", reason, nil)
			return false
		}
	}
	return true
}

func (a *Access) Repositories() []string {
	return slices.Collect(maps.Keys(a.repositories))
}

func ReadJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if contentType != "application/json" {
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil || !utf8.Valid(body) {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(target) != nil || decoder.Decode(new(any)) != io.EOF {
		return false
	}
	return true
}

func CreatedStatus(created bool) int {
	if created {
		return http.StatusCreated
	}
	return http.StatusOK
}

func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func Error(w http.ResponseWriter, status int, code, message string, details map[string]any) {
	WriteJSON(w, status, struct {
		Code      string         `json:"code"`
		Message   string         `json:"message"`
		RequestID string         `json:"requestId"`
		Details   map[string]any `json:"details,omitempty"`
	}{code, message, w.Header().Get("X-Request-ID"), details})
}
