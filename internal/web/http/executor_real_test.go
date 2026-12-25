package web

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/history"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
)

// newExecutorHistoryHandler 使用真实的 Executor HTTP Handler，避免测试替身与生产鉴权、错误映射分叉。
func newExecutorHistoryHandler(t *testing.T, db *sql.DB, scheduleToken, readerToken string) http.Handler {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h, err := executorhttp.NewHandler(ctx, executorhttp.Service{
		Runtime:       &executor.Runtime{Store: executor.NewMemoryStore()},
		History:       &history.Service{DB: db},
		ScheduleToken: scheduleToken,
		ReaderToken:   readerToken,
		Workers:       1,
	})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		shutdown, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		_ = h.Shutdown(shutdown)
	})
	return h
}
