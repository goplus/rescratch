// Package monitor 提供与业务服务解耦的本地监控快照和趋势查询。
package monitor

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type Sample struct {
	Service   string             `json:"service"`
	At        time.Time          `json:"at"`
	Metrics   map[string]float64 `json:"metrics"`
	Available bool               `json:"available"`
	Error     string             `json:"error,omitempty"`
}

type Store interface {
	Add(Sample) error
	Trend(time.Time, time.Time) []Sample
	Latest() []Sample
}

type FileStore struct {
	mu      sync.Mutex
	path    string
	samples []Sample
	Max     int
}

func NewFileStore(path string) (*FileStore, error) {
	s := &FileStore{path: path, Max: 200000}
	b, err := os.ReadFile(path)
	if err == nil {
		_ = json.Unmarshal(b, &s.samples)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return s, nil
}
func (s *FileStore) Add(v Sample) error {
	if v.At.IsZero() {
		v.At = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples = append(s.samples, v)
	if len(s.samples) > s.Max {
		s.samples = s.samples[len(s.samples)-s.Max:]
	}
	b, e := json.Marshal(s.samples)
	if e == nil {
		e = os.WriteFile(s.path, b, 0644)
	}
	return e
}
func (s *FileStore) Trend(from, to time.Time) []Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Sample, 0)
	for _, v := range s.samples {
		if !v.At.Before(from) && v.At.Before(to) {
			out = append(out, v)
		}
	}
	return out
}
func (s *FileStore) Latest() []Sample {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]Sample{}
	for _, v := range s.samples {
		if old, ok := m[v.Service]; !ok || v.At.After(old.At) {
			m[v.Service] = v
		}
	}
	out := make([]Sample, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

func Handler(store Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/monitor/snapshot", func(w http.ResponseWriter, r *http.Request) {
		var v Sample
		if json.NewDecoder(r.Body).Decode(&v) != nil || v.Service == "" || len(v.Metrics) > 100 {
			http.Error(w, "invalid snapshot", 400)
			return
		}
		if v.At.IsZero() {
			v.At = time.Now().UTC()
		}
		if err := store.Add(v); err != nil {
			http.Error(w, "store unavailable", 503)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/monitor/current", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, store.Latest()) })
	mux.HandleFunc("GET /api/monitor/trend", func(w http.ResponseWriter, r *http.Request) {
		to := time.Now().UTC()
		from := to.Add(-time.Hour)
		if raw := r.URL.Query().Get("from"); raw != "" {
			if t, e := time.Parse(time.RFC3339, raw); e == nil {
				from = t
			}
		}
		if raw := r.URL.Query().Get("to"); raw != "" {
			if t, e := time.Parse(time.RFC3339, raw); e == nil {
				to = t
			}
		}
		writeJSON(w, store.Trend(from, to))
	})
	mux.HandleFunc("GET /monitor/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(page))
	})
	return mux
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

const page = `<!doctype html><meta charset="utf-8"><title>Rescratch 监控</title><style>body{font:14px sans-serif;max-width:1100px;margin:2em auto}pre{background:#f5f5f5;padding:1em;white-space:pre-wrap}button{padding:.5em 1em}</style><h1>Rescratch 本地监控</h1><p>每 5 秒刷新一次，缺失数据不会显示为零。</p><button onclick="load()">刷新</button><pre id="out">加载中...</pre><script>async function load(){let [a,b]=await Promise.all([fetch('/api/monitor/current'),fetch('/api/monitor/trend')]);document.getElementById('out').textContent=JSON.stringify({current:await a.json(),trend:await b.json()},null,2)}load();setInterval(load,5000)</script>`
