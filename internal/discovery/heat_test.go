package discovery

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func sample(at time.Time, n Count) Observation {
	return Observation{
		ObservationID: at.Unix(),
		ObservedAt:    at,
		Metrics: Metrics{
			Views:     &n,
			Loves:     &n,
			Favorites: &n,
		},
	}
}
func TestHeatReplayAndBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	var ref Distribution
	for i, n := range []int{90, 85, 80} {
		ref[i] = make([]float64, 100)
		for j := n; j < 100; j++ {
			ref[i][j] = 60
		}
	}
	samples := []Observation{sample(now.Add(-day/2), 100), sample(now, 130)}
	h := Grade(samples, nil, 0, HeatSource{}, ref)
	if h.Score == nil || math.Abs(*h.Score-86.176470588) > 1e-6 || h.Level != 2 || !h.Next.Equal(now.Add(3*day)) || !h.ReferenceDay.Equal(now.Add(-12*time.Hour)) {
		t.Fatal(h)
	}
	if !reflect.DeepEqual(h, Grade(samples, nil, 0, HeatSource{}, ref)) {
		t.Fatal("non-deterministic replay")
	}
	shared := now.Add(-7*day + time.Second)
	if Grade(samples[1:], &shared, 0, HeatSource{}, Distribution{}).Level != 1 {
		t.Fatal("new project")
	}
	shared = shared.Add(-time.Second)
	if x := Grade(samples[1:], &shared, 0, HeatSource{}, Distribution{}); x.Level != 0 || !x.Next.Equal(now.Add(day)) {
		t.Fatal(x)
	}
	rapid := append([]Observation{sample(now.Add(-day), 100)}, samples...)
	if x := Grade(rapid, nil, 4, HeatSource{}, ref); x.Level != 1 || x.Reason != "rapid" {
		t.Fatal(x)
	}
	samples[1].Loves = nil
	ref[2] = ref[2][:99]
	if x := Grade(samples, nil, 0, HeatSource{}, ref); *x.Score != 90 || x.Percentiles[1] != nil || x.Percentiles[2] != nil {
		t.Fatal(x)
	}
	samples[1] = sample(now, 99)
	hold := Grade(samples, nil, 1, HeatSource{}, ref)
	if hold.Level != 1 || hold.Source.ConsecutiveDemotions != 1 || *hold.Score != 0 {
		t.Fatal(hold)
	}
	if x := Grade(samples, nil, 1, hold.Source, ref); x.Level != 2 || x.Source.ConsecutiveDemotions != 0 {
		t.Fatal(x)
	}
	if x := Grade(samples, nil, 2, hold.Source, Distribution{}); x.Level != 2 || x.Source.ConsecutiveDemotions != 0 {
		t.Fatal(x)
	}
}

func TestUnchangedAndMissing(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	var h HeatDecision
	var samples []Observation
	for i := range 4 {
		samples = append(samples, sample(now.Add(time.Duration(i)*30*day), 0))
		h = Grade(samples, nil, h.Level, h.Source, Distribution{})
	}
	if h.Level != 5 || !h.Next.Equal(now.Add(120*day)) {
		t.Fatal(h)
	}
	next := sample(h.Next, 1)
	if x := Grade(append(samples, next), nil, 5, h.Source, Distribution{}); x.Level != 0 || x.Source.CompleteSamples != 1 {
		t.Fatal(x)
	}
	next.Loves = nil
	if x := Grade(append(samples, next), nil, 5, h.Source, Distribution{}); x.Source.CompleteSamples != 0 || x.Source.UnchangedSince != nil {
		t.Fatal(x)
	}
}

func TestFollowBandsAndValue(t *testing.T) {
	for group, edges := range map[Group][]int{GroupRescan: {7, 30, 90, 180}, GroupRefresh: {2, 5, 11, 23}} {
		for i, n := range edges {
			if IntervalBand(group, time.Duration(n)*day-time.Second) != i || IntervalBand(group, time.Duration(n)*day) != i+1 {
				t.Fatal(group, n)
			}
		}
	}
	for i, days := range []int{7, 30, 90, 180, 180} {
		if RescanDelay(int32(i)) != time.Duration(days)*day {
			t.Fatal(i)
		}
	}
	refresh := FollowHistory{
		Group:       GroupRefresh,
		Positive:    4,
		Total:       5,
		AllPositive: 40,
		AllTotal:    100,
	}
	if _, value, _ := refresh.value(1, .2); value != 600 {
		t.Fatal(value)
	}
	rescan := FollowHistory{
		Group:       GroupRescan,
		Positive:    4,
		Total:       100,
		AllPositive: 100,
		AllTotal:    5000,
	}
	if _, value, _ := rescan.value(50, .01); value != 1500 {
		t.Fatal(value)
	}
	rescan = FollowHistory{Group: GroupRescan}
	if _, value, _ := rescan.value(50, .01); value != 500 {
		t.Fatal(value)
	}
	rescan.AllTotal = 1
	if _, value, _ := rescan.value(50, .01); value != 0 {
		t.Fatal(value)
	}
}
