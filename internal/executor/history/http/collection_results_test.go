package historyhttp

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"
)

func TestCollectionResultsQuery(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	limit, first, err := collectionResultsQuery(url.Values{"status": {"failed"}}, now)
	if err != nil || limit != 50 || !first.To.Equal(now) || !first.From.Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("default query: %+v, limit %d, err %v", first, limit, err)
	}
	for _, tc := range []struct {
		key, value string
		from, to   time.Time
	}{
		{"from", "2026-12-07T18:00:00+08:00", now.Add(-2 * time.Hour), now},
		{"to", "2026-12-07T18:00:00+08:00", now.Add(-26 * time.Hour), now.Add(-2 * time.Hour)},
	} {
		_, c, err := collectionResultsQuery(url.Values{tc.key: {tc.value}}, now)
		if err != nil || c.From != tc.from || c.To != tc.to {
			t.Fatalf("%s only: %+v, err %v", tc.key, c, err)
		}
	}

	first.FinishedAt = now.Add(-time.Microsecond)
	first.RunID = "00000000-0000-0000-0000-000000000011"
	first.ProjectID = 42
	encode := func(c collectionResultsCursor) string {
		t.Helper()
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(b)
	}
	marker := encode(first)
	t.Run("marker restores effective window and status", func(t *testing.T) {
		limit, got, err := collectionResultsQuery(url.Values{"marker": {marker}, "limit": {"1"}}, now.Add(time.Hour))
		if err != nil || limit != 1 || got != first {
			t.Fatalf("next query: %+v, limit %d, err %v", got, limit, err)
		}
	})
	t.Run("equivalent time offsets are accepted", func(t *testing.T) {
		_, got, err := collectionResultsQuery(url.Values{
			"marker": {marker}, "from": {"2026-12-06T20:00:00+08:00"}, "to": {"2026-12-07T20:00:00+08:00"}, "status": {"failed"},
		}, now)
		if err != nil || got != first {
			t.Fatalf("next query: %+v, err %v", got, err)
		}
	})
	wrongResource := first
	wrongResource.Resource = "runs"
	outsideWindow := first
	outsideWindow.FinishedAt = first.To
	for _, tc := range []struct {
		name string
		q    url.Values
		err  error
	}{
		{"blank time", url.Values{"from": {""}}, errInvalid},
		{"invalid time", url.Values{"to": {"tomorrow"}}, errInvalid},
		{"empty window", url.Values{"from": {now.Format(time.RFC3339)}, "to": {now.Format(time.RFC3339)}}, errInvalid},
		{"nonterminal status", url.Values{"status": {"pending"}}, errInvalid},
		{"unknown parameter", url.Values{"sort": {"asc"}}, errInvalid},
		{"duplicate parameter", url.Values{"limit": {"1", "2"}}, errInvalid},
		{"invalid limit", url.Values{"limit": {"201"}}, errInvalid},
		{"bad cursor", url.Values{"marker": {"!"}}, errMarker},
		{"cross resource", url.Values{"marker": {encode(wrongResource)}}, errMarker},
		{"invalid cursor position", url.Values{"marker": {encode(outsideWindow)}}, errMarker},
		{"changed from", url.Values{"marker": {marker}, "from": {"2026-12-06T13:00:00Z"}}, errMarker},
		{"changed to", url.Values{"marker": {marker}, "to": {"2026-12-07T13:00:00Z"}}, errMarker},
		{"changed status", url.Values{"marker": {marker}, "status": {""}}, errMarker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := collectionResultsQuery(tc.q, now); !errors.Is(err, tc.err) {
				t.Fatalf("got %v, want %v", err, tc.err)
			}
		})
	}
}
