package collect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
)

func TestWorkUploadRedirect(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			t.Error("redirect followed")
			return
		}
		http.Redirect(w, r, "/unexpected", http.StatusFound)
	}))
	defer srv.Close()
	if err := uploadForm(t.Context(), srv.Client(), api.UploadGrant{Endpoint: srv.URL}, []byte("source")); !errors.Is(err, api.ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestWorkSourceBudget(t *testing.T) {
	for _, slots := range []int{1, 2} {
		w := Worker{}
		w.scratch.MaxBytes = 64
		if slots == 2 {
			w.AssetBufferBytes = 64
		}
		w.ApplyExecutorLimits(0, slots)
		release, err := w.sourceBudget(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		_, err = w.sourceBudget(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("budget exceeded", err)
		}
		release()
		if len(w.sourceSlots) != 0 {
			t.Fatal("cancellation leaked a slot")
		}
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		release, err = w.sourceBudget(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
}
