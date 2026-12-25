package monitor

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFileStoreTrendAndLatest(t *testing.T) {
	path := t.TempDir() + "/samples.json"
	s, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	if err := s.Add(Sample{Service: "core", At: now, Metrics: map[string]float64{"queue": 2}, Available: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Add(Sample{Service: "core", At: now.Add(time.Second), Metrics: map[string]float64{"queue": 1}, Available: true}); err != nil {
		t.Fatal(err)
	}
	if got := s.Latest(); len(got) != 1 || got[0].Metrics["queue"] != 1 {
		t.Fatalf("latest=%v", got)
	}
	if got := s.Trend(now, now.Add(2*time.Second)); len(got) != 2 {
		t.Fatalf("trend=%v", got)
	}
	loaded, err := NewFileStore(path)
	if err != nil || len(loaded.Latest()) != 1 {
		t.Fatalf("reload=%v %v", loaded, err)
	}
}
func TestHandlerRejectsInvalidAndStoresSnapshot(t *testing.T) {
	s, _ := NewFileStore(t.TempDir() + "/samples.json")
	h := Handler(s)
	r := httptest.NewRequest(http.MethodPost, "/internal/monitor/snapshot", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status=%d", w.Code)
	}
	r = httptest.NewRequest(http.MethodPost, "/internal/monitor/snapshot", strings.NewReader(`{"service":"executor","metrics":{"running":2},"available":true}`))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("status=%d", w.Code)
	}
	r = httptest.NewRequest(http.MethodGet, "/api/monitor/current", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "executor") {
		t.Fatalf("body=%s", w.Body)
	}
}

func TestHandlerServesDashboard(t *testing.T) {
	store, _ := NewFileStore(t.TempDir() + "/samples.json")
	w := httptest.NewRecorder()
	h := Handler(store)
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/monitor/", nil))
	body := w.Body.String()
	for _, want := range []string{"本地采集监控", "Core 队列深度", "Executor 资源压力", "setInterval(load,5000)"} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard missing %q", want)
		}
	}
}
