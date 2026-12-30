package schedulerhttp

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// ExecutorPullConfig 绑定执行器令牌与内存 Ready Queue。
type ExecutorPullConfig struct {
	Queue  *scheduler.ReadyQueue
	Puller interface {
		Pull(context.Context, api.PullIdentity, api.PullRequest, string) (api.PullResponse, error)
	}
	Tokens map[string]string // 令牌到稳定 Executor ID
}

// NewExecutorPullHandler 负责认证和请求解码，领取与租约持久化由 Puller 完成。
func NewExecutorPullHandler(cfg ExecutorPullConfig) (http.Handler, error) {
	if cfg.Queue == nil && cfg.Puller == nil || len(cfg.Tokens) == 0 {
		return nil, errors.New("ready queue and executor tokens are required")
	}
	for token, id := range cfg.Tokens {
		if token == "" || id == "" {
			return nil, errors.New("executor token and ID are required")
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != api.ExecutorPullPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		token := r.Header.Get("Authorization")
		if len(token) < len("Bearer ") || token[:len("Bearer ")] != "Bearer " {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		token = token[len("Bearer "):]
		executorID := ""
		for configured, id := range cfg.Tokens {
			if subtle.ConstantTimeCompare([]byte(configured), []byte(token)) == 1 {
				executorID = id
				break
			}
		}
		if executorID == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		identity := api.PullIdentity{ExecutorID: executorID, SessionID: r.Header.Get("X-Executor-Session")}
		var request api.PullRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&request) != nil {
			writePullError(w, http.StatusBadRequest, "INVALID_PULL_REQUEST")
			return
		}
		key := r.Header.Get("Idempotency-Key")
		puller := cfg.Puller
		if puller == nil {
			puller = cfg.Queue
		}
		response, err := puller.Pull(r.Context(), identity, request, key)
		if errors.Is(err, scheduler.ErrPullIdempotencyReuse) {
			writePullError(w, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED")
			return
		}
		if err != nil {
			writePullError(w, http.StatusBadRequest, "INVALID_PULL_REQUEST")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}), nil
}

func writePullError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code})
}
