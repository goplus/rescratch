package collect

import (
	"context"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

func TestArchiveStages(t *testing.T) {
	up := newParallelUpstream(t, 4, 10*time.Millisecond)
	srv := httptest.NewTLSServer(up.handler(t))
	defer srv.Close()
	var r Result
	archive := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
	c := up.collector(srv, archive, &r)
	c.Archive = measuredArchive{archive}
	c.assetSlots = make(chan struct{}, 2)
	a := new(archiveTiming)
	ctx := context.WithValue(t.Context(), archiveTimingKey{}, a)
	if err := c.Process(ctx, uuid.New(), ProjectTask{ProjectID: parallelProject}); err != nil {
		t.Fatal(err)
	}
	for key, n := range map[string]int64{"source_download": 1, "source_parse": 1, "metadata": 1, "state": 1, "assets_wall": 1, "asset_wait": 4, "asset_download": 4, "asset_check": 4, "asset_put": 4, "thumbnail_download": 1, "uploading": 6} {
		if a.stages[key].Count != n {
			t.Fatalf("%s: %v", key, a.stages)
		}
	}
	if a.stages["asset_download"].TotalUS < 40000 {
		t.Fatal(a.stages)
	}
}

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
	db, run, cfg, archive, catalog := workerWithPorts(t)
	w := newTestWorker(db, cfg, archive, catalog)
	timing := new(archiveTiming)
	ctx := context.WithValue(t.Context(), archiveTimingKey{}, timing)
	if _, _, err := w.collector.Scratch.Metadata(ctx, scratch.RequestKey{Run: run, Project: workerProject}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"request_audit", "upstream_request"} {
		if timing.stages[key].Count != 1 {
			t.Fatal(timing.stages)
		}
	}
}
