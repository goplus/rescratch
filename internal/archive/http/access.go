// Package archivehttp 为作品归档和附件接口提供认证、授权和 JSON 响应。
package archivehttp

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

type Access struct {
	digests map[string][sha256.Size]byte
}

func NewAccess(credentials map[string]string) *Access {
	a := &Access{digests: make(map[string][sha256.Size]byte, len(credentials))}
	for identity, token := range credentials {
		a.digests[identity] = sha256.Sum256([]byte(token))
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

func matchesNumberedRepo(repo, prefix string) bool {
	suffix, ok := strings.CutPrefix(repo, prefix)
	if prefix == "" || !ok {
		return false
	}
	id, err := strconv.ParseInt(suffix, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == suffix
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
