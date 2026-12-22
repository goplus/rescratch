package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type authorized struct{ http.RoundTripper }

func (a authorized) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer test-read-only")
	return a.RoundTripper.RoundTrip(r)
}

func TestAuthorizedMetricsPagination(t *testing.T) {
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	to := from.AddDate(0, 0, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/catalog/metrics/batch-read" || r.Method != "POST" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-read-only" {
			w.WriteHeader(403)
			return
		}
		var q request
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.Limit != 500 || len(q.Fields) != 3 || q.From != from || q.To != to {
			t.Error(q, err)
			w.WriteHeader(400)
			return
		}
		const first = `{"observationId":1,"observedAt":"2026-12-01T00:00:00Z","views":0,"loves":null}`
		if q.Cursor == nil {
			fmt.Fprintf(w, `{"items":[{"projectId":1,"status":"ok","samples":[%s]}],"nextCursor":"position"}`, first)
			return
		}
		if *q.Cursor != "position" || len(q.IDs) != 2 {
			w.WriteHeader(400)
			return
		}
		switch q.IDs[1] {
		case 3:
			w.WriteHeader(410)
		case 4:
			fmt.Fprint(w, `{"items":[{"projectId":4,"status":"unavailable"}]}`)
		case 5:
			fmt.Fprint(w, `{"items":[],"nextCursor":"position"}`)
		case 6:
			fmt.Fprint(w, `{"items":[]}`)
		default:
			fmt.Fprintf(w, `{"items":[{"projectId":1,"status":"ok","samples":[%s,{"observationId":2,"observedAt":"2026-12-01T01:00:00Z","views":0}]},{"projectId":2,"status":"no_samples","samples":[]}]}`, first)
		}
	}))
	defer server.Close()
	c := Client{
		HTTP:    server.Client(),
		BaseURL: server.URL,
	}
	read := func(id d.ProjectID) (map[d.ProjectID][]d.Observation, error) {
		return c.ReadMetrics(context.Background(), []d.ProjectID{1, id}, from, to)
	}
	if _, err := read(2); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	c.HTTP.Transport = authorized{c.HTTP.Transport}
	got, err := read(2)
	if err != nil || len(got) != 2 || len(got[1]) != 2 || got[1][0].Loves != nil || *got[1][0].Views != 0 || len(got[2]) != 0 {
		t.Fatal(got, err)
	}
	for id, want := range map[d.ProjectID]error{1: d.ErrConflict, 3: d.ErrCursorExpired, 4: ErrUnavailable, 5: d.ErrConflict, 6: d.ErrConflict} {
		if partial, err := read(id); partial != nil || !errors.Is(err, want) {
			t.Fatal(id, err)
		}
	}
}
