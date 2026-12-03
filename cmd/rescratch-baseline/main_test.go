package main

import (
	"testing"
	"time"
)

func TestHourlyCoverage(t *testing.T) {
	var rows []sample
	for _, k := range endpoints {
		for hour := 0; hour < 24; hour++ {
			for ms := 1; ms <= 20; ms++ {
				rows = append(rows, sample{At: time.Date(2026, 1, 1, hour, 0, 0, 0, time.UTC), Endpoint: k, OK: true, Millis: int64(ms)})
			}
		}
	}
	r, err := summarize(rows, 0.2)
	if err != nil || r.Hourly["asset"][9].Count != 20 || r.P95Millis["asset"][9] != 19 {
		t.Fatalf("unexpected hourly distribution: %v", err)
	}
	if _, err = summarize(rows[:len(rows)-20], 0.2); err == nil {
		t.Fatal("missing control hour accepted")
	}
}
