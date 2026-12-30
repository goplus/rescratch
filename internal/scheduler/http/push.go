package schedulerhttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

type PushService interface {
	Push(context.Context, api.PullIdentity, string, api.PushRequest) (api.PushResponse, error)
}

func NewExecutorPushHandler(tokens map[string]string, service PushService) (http.Handler, error) {
	if len(tokens) == 0 || service == nil {
		return nil, errors.New("executor tokens and push service are required")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != api.ExecutorPushPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		executorID, ok := executorFromToken(tokens, r.Header.Get("Authorization"))
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			writePullError(w, http.StatusBadRequest, "IDEMPOTENCY_KEY_REQUIRED")
			return
		}
		var request api.PushRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&request) != nil {
			writePullError(w, http.StatusBadRequest, "INVALID_REPORT")
			return
		}
		identity := api.PullIdentity{ExecutorID: executorID, SessionID: r.Header.Get("X-Executor-Session")}
		response, err := service.Push(r.Context(), identity, key, request)
		if errors.Is(err, scheduler.ErrPullIdempotencyReuse) {
			writePullError(w, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED")
			return
		}
		if err != nil {
			writePullError(w, http.StatusBadRequest, "INVALID_REPORT")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}), nil
}

func executorFromToken(tokens map[string]string, header string) (string, bool) {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || header[:len(prefix)] != prefix {
		return "", false
	}
	id, ok := tokens[header[len(prefix):]]
	return id, ok && id != ""
}

func pushDigest(request api.PushRequest) string {
	b, _ := json.Marshal(request)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
