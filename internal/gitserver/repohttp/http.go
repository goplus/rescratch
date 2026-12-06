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
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

type Access struct {
	digests        map[string][sha256.Size]byte
	repositories   map[string]bool
	deny           func(*http.Request, string) string
	numberedCaller string
	numberedPrefix string
}

// Operation 决定路由可否使用按编号授予的权限。通用仓库操作仍须逐仓授权。
type Operation int

const (
	RepositoryOperation Operation = iota
	ArchiveOperation
)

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

// WithNumberedRepositories 为指定身份增加一组以规范正整数结尾的仓库。
// 指针接收者：调用方必须使用返回值，避免在副本上设置而不生效。
func (a *Access) WithNumberedRepositories(caller, prefix string) *Access {
	a.numberedCaller, a.numberedPrefix = caller, prefix
	return a
}

// NumberedPrefix 同时限定接口访问和跨仓库素材复用的来源。
func (a *Access) NumberedPrefix(caller string) string {
	if caller == a.numberedCaller {
		return a.numberedPrefix
	}
	return ""
}

func (a *Access) Allow(w http.ResponseWriter, r *http.Request, repo, caller string, operation Operation) bool {
	archiveAllowed := operation == ArchiveOperation && matchesNumberedRepo(repo, a.NumberedPrefix(caller))
	if !a.repositories[repo] && !archiveAllowed {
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

func matchesNumberedRepo(repo, prefix string) bool {
	suffix, ok := strings.CutPrefix(repo, prefix)
	if prefix == "" || !ok {
		return false
	}
	id, err := strconv.ParseInt(suffix, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == suffix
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
