package postgres

import (
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDistributionReversible(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var med, mean distribution
	var values []fraction
	check := func(v fraction, sign int) {
		t.Helper()
		med.change(v, false, sign)
		mean.change(v, true, sign)
		a, b := med.read(), mean.read()
		if int(a.Count) != len(values) || b.Count != a.Count || med.tree.count() != len(values) {
			t.Fatal(a, b, len(values))
		}
		if len(values) == 0 {
			if a.Rate != nil || b.Rate != nil {
				t.Fatal("nonempty statistics")
			}
			return
		}
		slices.SortFunc(values, func(x, y fraction) int { return x.rat().Cmp(y.rat()) })
		mid := values[len(values)/2].rat()
		mid.Add(mid, values[(len(values)-1)/2].rat())
		mid.Quo(mid, big.NewRat(2, 1))
		sum := new(big.Rat)
		for _, x := range values {
			sum.Add(sum, x.rat())
		}
		if mid.Cmp(a.Rate) != 0 || sum.Quo(sum, big.NewRat(int64(len(values)), 1)).Cmp(b.Rate) != 0 {
			t.Fatal(a, b, values)
		}
	}
	for i := range 128 {
		v := fraction{rng.Int64N(13), 1 + rng.Int64N(7)}
		if i < 2 {
			v = fraction{math.MaxInt64 - int64(i), math.MaxInt64 - 2}
		}
		values = append(values, v)
		check(v, 1)
	}
	for len(values) > 0 {
		i := rng.IntN(len(values))
		v := values[i]
		values = slices.Delete(values, i, i+1)
		check(v, -1)
	}
}

func TestRollingWindows(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	x := newIndex()
	x.advance(now)
	at := now.Add(-day)
	o := observation{id: "first", group: d.GroupArchive, objects: 1, confirmed: new(true), at: at, applied: now, download: -1, upload: 0, duration: 2, success: true}
	x.replace(o)
	x.replace(o)
	o.id = "incremental"
	o.incremental = true
	o.confirmed = new(false)
	x.replace(o)
	o.id = "unconfirmed"
	o.confirmed = nil
	x.replace(o)
	o.id = "save"
	o.save = true
	o.confirmed = new(true)
	x.replace(o)
	var in d.CollectionInputs
	x.collection(d.GroupArchive, 1, &in)
	if in.Confirmed != 1 || in.Success != 1 || in.Total != 2 || in.Saved != 1 || in.History.Download.Count != 0 || in.History.Upload.Count != 1 || in.History.Upload.Rate.Sign() != 0 {
		t.Fatal(in)
	}
	from := at.Add(-2 * day)
	x.replace(observation{id: "comments", group: d.GroupComments, page: 2, project: 4, at: at, applied: now, confirmed: new(true), from: &from, to: &at, added: 9, pageAdded: 5})
	c := d.CollectionInputs{Page: 3}
	x.collection(d.GroupComments, 4, &c)
	if c.Days != 2 || c.Growth != 9 || c.Added != 5 || c.Confirmed != 1 {
		t.Fatal(c)
	}
	x.advance(at.Add(7 * day))
	x.collection(d.GroupComments, 4, &c)
	if c.Confirmed != 1 {
		t.Fatal("inclusive window")
	}
	x.advance(at.Add(7*day + time.Microsecond))
	x.collection(d.GroupComments, 4, &c)
	if c.Confirmed != 0 || c.Growth != 9 {
		t.Fatal(c)
	}
	x.replace(observation{id: "late", group: d.GroupRescan, at: at, applied: at.Add(29 * day), objects: 10, workers: 2, band: 1, total: 10, positive: 3})
	if len(x.outcomes) == 0 || x.outcomes[bucket{group: d.GroupRescan, band: 1}].total != 0 {
		t.Fatal(x.outcomes)
	}
	x.advance(at.Add(31 * day))
	if len(x.resources) != 0 || x.outcomes[bucket{group: d.GroupRescan, band: 1}].total != 10 || len(x.active) != 1 {
		t.Fatal(x.outcomes, len(x.active))
	}
	x.advance(at.Add(91 * day))
	if len(x.active)+len(x.outcomes)+len(x.due) != 0 {
		t.Fatal("expired contributions retained")
	}
}

func TestEstimateOwnershipAndLateCommit(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	s, other := &Store{DB: db}, &Store{DB: db}
	now := time.Now().UTC()
	if err := s.StartEstimates(ctx, now); err != nil {
		t.Fatal(err)
	}
	defer s.Estimates.Close()
	if err := other.StartEstimates(ctx, now); err == nil {
		other.Estimates.Close()
		t.Fatal("second owner")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("INSERT INTO discovery.estimate_changes(task_id) VALUES('late')"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("INSERT INTO discovery.estimate_changes(task_id) SELECT i::text FROM generate_series(1,520) i"); err != nil {
		t.Fatal(err)
	}
	check := func() {
		if !s.Estimates.snapshot(ctx, now, func(*index) {}) {
			t.Fatal("fallback")
		}
		var n int
		if err := db.QueryRow("SELECT count(*) FROM discovery.estimate_changes").Scan(&n); err != nil || n != 0 {
			t.Fatal(n, err)
		}
	}
	check()
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check()
	if s.Estimates.snapshot(ctx, now.Add(-day), func(*index) {}) {
		t.Fatal("historical time must fall back")
	}
	s.Estimates.Clock = func() time.Time { return now.Add(time.Hour) }
	if !s.Estimates.snapshot(ctx, now.Add(-day), func(x *index) {
		if !x.asOf.Equal(now.Add(time.Hour).Truncate(time.Microsecond)) {
			t.Fatal(x.asOf)
		}
	}) {
		t.Fatal("live clock")
	}
	s.Estimates.Close()
	if err = other.StartEstimates(ctx, now); err != nil {
		t.Fatal(err)
	}
	defer other.Estimates.Close()
	if _, err = db.Exec("DROP TABLE discovery.estimate_changes"); err != nil {
		t.Fatal(err)
	}
	if other.Estimates.snapshot(ctx, now, func(*index) {}) || other.Estimates.x != nil {
		t.Fatal("invalid cache reused")
	}
}
