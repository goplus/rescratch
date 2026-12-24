package archivehttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
)

type metricsService struct {
	*storage.Service
	response archive.MetricsBatchReadResponse
	err      error
}

func (s metricsService) ReadMetrics(_ context.Context, _ archive.MetricsBatchReadRequest) (archive.MetricsBatchReadResponse, error) {
	return s.response, s.err
}

func TestMetricsBatchReadRoute(t *testing.T) {
	want := archive.MetricsBatchReadResponse{Items: []archive.MetricsBatchReadItem{{ProjectID: 1, Status: "no_samples", Samples: []archive.MetricsBatchReadSample{}}}}
	h, err := NewHandlerWithReader(metricsService{Service: storage.NewCatalog(nil, nil), response: want}, nil, "publisher-token", "", "reader-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(archiveapi.MetricsBatchReadRequest{ProjectIDs: []int64{1}, From: time.Now().Add(-time.Hour), To: time.Now(), Fields: []string{"views", "loves", "favorites"}, Limit: 1})
	request := func(token string, data []byte) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/internal/v1/catalog/metrics/batch-read", bytes.NewReader(data))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if got := request("reader-token", body); got.Code != http.StatusOK || !bytes.Contains(got.Body.Bytes(), []byte(`"no_samples"`)) {
		t.Fatalf("reader response %d %s", got.Code, got.Body)
	}
	if got := request("reader-token", []byte("{")); got.Code != http.StatusBadRequest {
		t.Fatalf("invalid body status %d", got.Code)
	}
	if got := request("publisher-token", body); got.Code != http.StatusOK {
		t.Fatalf("publisher status %d", got.Code)
	}
}
