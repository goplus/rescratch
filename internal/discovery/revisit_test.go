package discovery_test

import (
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestRevisitPolicy(t *testing.T) {
	p := d.RevisitPolicy{Daily: [3]int64{50, 10, 5}, Retry: time.Hour}
	changed, same := true, false
	zero, elapsed, views, drop := int64(0), int64(172800), int64(100), int64(-1)
	flat := &d.Changes{Source: &same, Seconds: &elapsed, Views: &zero, Loves: &zero, Favorites: &zero}
	for _, tc := range []struct {
		name        string
		prior, want int
		changes     *d.Changes
	}{
		{"new", 0, 1, flat}, {"missing", 3, 3, nil}, {"source", 4, 1, &d.Changes{Source: &changed}},
		{"growth", 4, 3, &d.Changes{Seconds: &elapsed, Views: &views}},
		{"unknown source", 2, 2, &d.Changes{Seconds: &elapsed, Views: &zero, Loves: &zero, Favorites: &zero}},
		{"missing count", 2, 2, &d.Changes{Seconds: &elapsed, Views: &zero, Loves: &zero, Source: &same}},
		{"decline", 2, 2, &d.Changes{Seconds: &elapsed, Views: &drop, Loves: &zero, Favorites: &zero, Source: &same}},
		{"flat", 2, 3, flat}, {"max", 5, 5, flat},
	} {
		if got := p.NextLevel(tc.prior, tc.changes); got != tc.want {
			t.Errorf("%s got %d want %d", tc.name, got, tc.want)
		}
	}
}
