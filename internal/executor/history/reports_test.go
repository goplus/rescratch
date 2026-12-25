package history

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"
)

func TestReportHelpersAndPagination(t *testing.T) {
	if !canonicalID("00000000-0000-0000-0000-000000000001") || canonicalID("1") || canonicalID("00000000-0000-0000-0000-000000000000") {
		t.Fatal("canonicalID validation failed")
	}
	for _, tc := range []struct {
		raw  string
		want int
		ok   bool
	}{{"", 50, true}, {"1", 1, true}, {"200", 200, true}, {"0", 0, false}, {"201", 0, false}, {"01", 0, false}, {"x", 0, false}} {
		q := url.Values{}
		if tc.raw != "" {
			q.Set("limit", tc.raw)
		}
		got, err := reportLimit(q)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("reportLimit(%q) = %d, %v", tc.raw, got, err)
		}
	}
	for _, resource := range []string{"runs", "results"} {
		limit, c, err := pagination(url.Values{"limit": {"1"}}, resource, "run", "complete")
		if err != nil || limit != 1 || c.Resource != resource {
			t.Fatalf("pagination(%s) = %+v, %d, %v", resource, c, limit, err)
		}
	}
	for _, q := range []url.Values{{"limit": {"201"}}, {"marker": {"!"}}} {
		if _, _, err := pagination(q, "runs", "", ""); err == nil {
			t.Errorf("pagination accepted %v", q)
		}
	}
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	c := cursor{Version: 1, Resource: "runs", At: &at, BeforeID: "00000000-0000-0000-0000-000000000001"}
	marker := encodeCursor(c)
	if _, got, err := pagination(url.Values{"marker": {marker}}, "runs", "", ""); err != nil || got.BeforeID != c.BeforeID || got.At == nil {
		t.Fatalf("valid runs marker = %+v, %v", got, err)
	}
	bad := c
	bad.BeforeID = "1"
	if _, _, err := pagination(url.Values{"marker": {encodeCursor(bad)}}, "runs", "", ""); !errors.Is(err, errMarker) {
		t.Fatalf("bad runs marker = %v", err)
	}
}

func TestCollectionResultsQueryValidation(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 123456000, time.UTC)
	limit, c, err := collectionResultsQuery(url.Values{"from": {"2026-12-06T12:00:00Z"}, "to": {"2026-12-07T12:00:00Z"}, "status": {"failed"}, "limit": {"2"}}, now)
	if err != nil || limit != 2 || c.Status != "failed" || !c.From.Before(c.To) {
		t.Fatalf("valid collection query = %+v, %d, %v", c, limit, err)
	}
	for _, q := range []url.Values{{"status": {"pending"}}, {"from": {"bad"}}, {"unknown": {"x"}}, {"limit": {"0"}}} {
		if _, _, err := collectionResultsQuery(q, now); !errors.Is(err, errInvalid) {
			t.Errorf("collection query %v = %v", q, err)
		}
	}
	b := collectionResultsCursor{Version: 1, Resource: "collection-results", From: now.Add(-time.Hour), To: now, Status: "failed", FinishedAt: now.Add(-time.Minute), RunID: "00000000-0000-0000-0000-000000000001", ProjectID: 1}
	raw, _ := json.Marshal(b)
	marker := base64.RawURLEncoding.EncodeToString(raw)
	if _, got, err := collectionResultsQuery(url.Values{"marker": {marker}}, now.Add(time.Hour)); err != nil || got != b {
		t.Fatalf("valid collection marker = %+v, %v", got, err)
	}
}
