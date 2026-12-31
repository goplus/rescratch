package collect

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

func TestArchiveTimingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := new(Worker)
		if _, err := w.Operations().Archive(t.Context(), handler.ProjectArchivePayload{}, executor.Progress{}); err == nil {
			t.Fatal("无效派发被接受")
		}
		if w.archiveStats.stages["failure"].Count != 1 {
			t.Fatal(w.archiveStats.stages)
		}
		a := new(archiveTiming)
		ctx := context.WithValue(t.Context(), archiveTimingKey{}, a)
		_, stop := measure(ctx, "publishing")
		time.Sleep(time.Second)
		stop()
		stop()
		if a.stages["publishing"] != (archiveSample{1, 1000000, 1000000}) {
			t.Fatal(a.stages)
		}
		time.Sleep(10 * time.Second)
		w.archiveStats.record(time.Now(), a, false)
		if w.archiveStats.stages != nil {
			t.Fatal("窗口未清空")
		}
		w.archiveStats.record(time.Now().Add(-20*time.Second), new(archiveTiming), false)
		if w.archiveStats.stages["success"].Count != 1 {
			t.Fatal("上个窗口开始的任务重复切窗")
		}
	})
}

func TestArchiveAuditTiming(t *testing.T) {
	db, run, cfg, catalog := workerWithPorts(t)
	w := NewWorker(db, cfg, nil, catalog)
	timing := new(archiveTiming)
	ctx := context.WithValue(t.Context(), archiveTimingKey{}, timing)
	if _, _, err := w.scratch.Metadata(ctx, upstream.RequestKey{Run: run, Project: workerProject}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"request_audit", "upstream_request"} {
		if timing.stages[key].Count != 1 {
			t.Fatal(timing.stages)
		}
	}
}
