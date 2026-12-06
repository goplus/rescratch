package collection

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/goplus/rescratch/model"
)

type noopGate struct{}

func (noopGate) Wait(context.Context) error                                      { return nil }
func (noopGate) Observe(model.RequestAttempt, time.Duration) *model.ControlEvent { return nil }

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
		Audit:     func(context.Context, model.RequestAttempt) error { return nil },
		Attempts:  1,
		MaxBytes:  1 << 20,
		UserAgent: "rescratch",
	}
	if _, err := scratch.get(t.Context(), requestKey{}, model.EndpointMetadata, "project:1", server.URL, nil); err != nil {
		t.Fatal(err)
	}
	if got != "rescratch" {
		t.Fatalf("User-Agent %q", got)
	}
}
