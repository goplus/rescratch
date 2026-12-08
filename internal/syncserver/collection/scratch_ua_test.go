package collection

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

type noopGate struct{}

func (noopGate) Wait(context.Context) error                                            { return nil }
func (noopGate) Observe(runmodel.RequestAttempt, time.Duration) *runmodel.ControlEvent { return nil }

func TestScratchSendsUserAgent(t *testing.T) {
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		io.WriteString(w, `{"id":1,"public":true}`)
	}))
	defer server.Close()
	scratch := Scratch{
		Client:    server.Client(),
		Gate:      noopGate{},
		Audit:     func(context.Context, runmodel.RequestAttempt) error { return nil },
		Attempts:  1,
		MaxBytes:  1 << 20,
		UserAgent: "rescratch",
	}
	if _, err := scratch.get(t.Context(), requestKey{}, archiveapi.EndpointMetadata, "project:1", server.URL, nil); err != nil {
		t.Fatal(err)
	}
	if got != "rescratch" {
		t.Fatalf("User-Agent %q", got)
	}
}
