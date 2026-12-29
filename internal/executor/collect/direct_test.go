package collect

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	api "github.com/goplus/rescratch/api/archive"
)

type controlStub struct {
	prepare, confirm int
}

func (s *controlStub) PrepareUpload(ctx context.Context, repo string, items []api.UploadIntent) ([]api.UploadGrant, error) {
	s.prepare++
	ctx.Value(meterKey{}).(*meter).upload.Add(101)
	out := make([]api.UploadGrant, len(items))
	for i, v := range items {
		out[i].ID = v.Repo
	}
	return out, nil
}
func (s *controlStub) CompleteUpload(ctx context.Context, repo string, items []api.UploadConfirmation) ([]api.UploadGrant, error) {
	s.confirm++
	ctx.Value(meterKey{}).(*meter).upload.Add(99)
	out := make([]api.UploadGrant, len(items))
	for i, v := range items {
		out[i].ID = v.ID
	}
	return out, nil
}
func TestDirectSharedControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := new(controlStub)
		queues := newUploadQueues(s)
		var meters [8]meter
		var wg sync.WaitGroup
		for i := range meters {
			wg.Go(func() {
				repo := "scratch-" + strconv.Itoa(i+1)
				grant, e := queues.prepare.Do(t.Context(), controlItem[api.UploadIntent]{api.UploadIntent{Repo: repo}, &meters[i]})
				if e != nil || grant.ID != repo {
					t.Error(grant.ID, e)
					return
				}
				result, e := queues.complete.Do(t.Context(), controlItem[api.UploadConfirmation]{api.UploadConfirmation{Repo: repo, ID: grant.ID}, &meters[i]})
				if e != nil || result.ID != repo {
					t.Error(result.ID, e)
				}
			})
		}
		wg.Wait()
		var total int64
		for i := range meters {
			n := meters[i].upload.Load()
			if n < 24 || n > 26 {
				t.Error(n)
			}
			total += n
		}
		if total != 200 || s.prepare != 1 || s.confirm != 1 {
			t.Fatal(total, s.prepare, s.confirm)
		}
	})
}

func TestDirectDataAndControl(t *testing.T) {
	data := []byte(strings.Repeat("file", 1024))
	var transfers, confirms, puts atomic.Int32
	bucket := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		transfers.Add(1)
		if r.Header.Get("Authorization") != "" || r.FormValue("key") != "stage" || r.FormValue("token") != "short" {
			t.Error("wrong credentials")
		}
		file, _, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			return
		}
		defer file.Close()
		got, e := io.ReadAll(file)
		if e != nil || string(got) != string(data) {
			t.Error("body mismatch")
		}
	}))
	defer bucket.Close()
	old := directClient
	directClient = &http.Client{Transport: ArchiveTransport{Base: bucket.Client().Transport}}
	defer func() { directClient = old }()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer publisher" {
			t.Error("missing archive authorization")
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/prepare"):
			json.NewEncoder(w).Encode([]api.UploadGrant{{State: "upload", ID: "id", Key: "stage", Token: "short", Endpoint: bucket.URL}})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			if confirms.Add(1) == 1 {
				w.WriteHeader(503)
				return
			}
			json.NewEncoder(w).Encode([]api.UploadGrant{{State: "ready", ID: "id"}})
		case r.Method == "PUT":
			puts.Add(1)
			w.WriteHeader(201)
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer server.Close()
	a := api.RepositoryClient{Client: server.Client(), BaseURL: server.URL, Token: "publisher", MaxObjectBytes: 64 << 20}
	c := Collector{Archive: measuredArchive{a}, directMin: 1}
	m := new(meter)
	timing := new(archiveTiming)
	ctx := context.WithValue(context.WithValue(t.Context(), archiveTimingKey{}, timing), meterKey{}, m)
	if err := c.putFile(ctx, "scratch-1", "project.json", objectOf(data), "", data); err != nil {
		t.Fatal(err)
	}
	if transfers.Load() != 1 || confirms.Load() != 2 || puts.Load() != 0 || m.upload.Load() < int64(len(data)) {
		t.Fatal("unexpected data path", transfers.Load(), confirms.Load(), puts.Load(), m.upload.Load())
	}
	if timing.stages["direct_upload"].Count != 1 || timing.stages["direct_confirm"].Count != 2 {
		t.Fatal(timing.stages)
	}
	c.directMin = int64(len(data) + 1)
	if err := c.putFile(ctx, "scratch-1", "project.json", objectOf(data), "", data); err != nil || puts.Load() != 1 {
		t.Fatal(err)
	}
}

func TestDirectSourceReleasesBudgetBeforeAssets(t *testing.T) {
	w := Worker{DirectUploadMinBytes: 1, AssetBufferBytes: 64 << 20}
	w.collector.Scratch.MaxBytes = 64 << 20
	w.ApplyExecutorLimits(0, 1)
	c := w.collector
	release, err := c.sourceBudget(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(c.bodySlots) != 1 || c.bodyBytes.TryAcquire(1) {
		t.Fatal("source bypassed shared budget")
	}
	release()
	release()
	if len(c.bodySlots) != 0 || !c.bodyBytes.TryAcquire(64<<20) {
		t.Fatal("source blocks subsequent assets")
	}
	c.bodyBytes.Release(64 << 20)
}
