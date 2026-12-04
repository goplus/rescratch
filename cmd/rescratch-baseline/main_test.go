package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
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

type probeTransport func(*http.Request) (*http.Response, error)

func (f probeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestProbeSamplesBothCDNsForScratch2(t *testing.T) {
	const asset = "0123456789abcdef0123456789abcdef.wav"
	var hosts []string
	p := probe{log: json.NewEncoder(io.Discard)}
	p.client = &http.Client{Transport: probeTransport(func(r *http.Request) (*http.Response, error) {
		p.next = time.Time{}
		body := ""
		switch r.URL.Host {
		case "api.scratch.mit.edu":
			body = `{"id":1,"public":true}`
		case "projects.scratch.mit.edu":
			body = `{"objName":"Stage","sounds":[{"md5":"` + asset + `"}]}`
		case "assets.scratch.mit.edu", "cdn.assets.scratch.mit.edu":
			hosts = append(hosts, r.URL.Host)
			if r.URL.Path != "/internalapi/asset/"+asset+"/get/" {
				t.Errorf("unexpected asset path: %s", r.URL.Path)
			}
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	if err := p.cycle(t.Context(), "1", "https://control.example"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(hosts, ","); got != "assets.scratch.mit.edu,cdn.assets.scratch.mit.edu" {
		t.Fatalf("unexpected CDN requests: %s", got)
	}
}
