package scheduler

import (
	"encoding/json"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func exampleSpec() api.TaskSpec {
	return api.TaskSpec{
		Submitter:  "catalog",
		WorkKey:    "round-1",
		Group:      "inspect",
		TaskType:   "page.v1",
		Payload:    json.RawMessage(`{"items":[9007199254740992,2],"params":{"x":true,"y":0}}`),
		EligibleAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func TestInputDigest(t *testing.T) {
	a := exampleSpec()
	want, err := PrepareTask(a)
	if err != nil || len(want.InputDigest) != 64 {
		t.Fatal(want, err)
	}
	b := a
	b.Payload = json.RawMessage(`{ "params" : {"y":0, "x":true}, "items":[9007199254740992,2] }`)
	b.EligibleAt = b.EligibleAt.In(time.FixedZone("east", 8*3600))
	b.EstimatedDurationMS = new(int64(100))
	b.ExpectedValue = 123
	b.EstimatedUsage = api.ResourceVector{api.DownloadBytes: 42}
	if got, err := PrepareTask(b); err != nil || got.InputDigest != want.InputDigest {
		t.Fatalf("same input: %s %v", got.InputDigest, err)
	}
	later := a.EligibleAt.Add(time.Hour)
	for name, change := range map[string]func(*api.TaskSpec){
		"type":     func(s *api.TaskSpec) { s.TaskType = "page.v2" },
		"group":    func(s *api.TaskSpec) { s.Group = "other" },
		"dedupe":   func(s *api.TaskSpec) { s.DedupeKey = new("new-key") },
		"eligible": func(s *api.TaskSpec) { s.EligibleAt = later },
		"due":      func(s *api.TaskSpec) { s.DueAt = &later },
		"expires":  func(s *api.TaskSpec) { s.ExpiresAt = &later },
		"large id": func(s *api.TaskSpec) {
			s.Payload = json.RawMessage(`{"items":[9007199254740993,2],"params":{"x":true,"y":0}}`)
		},
		"order": func(s *api.TaskSpec) {
			s.Payload = json.RawMessage(`{"items":[2,9007199254740992],"params":{"x":true,"y":0}}`)
		},
	} {
		s := a
		change(&s)
		if got, err := PrepareTask(s); err != nil || got.InputDigest == want.InputDigest {
			t.Errorf("%s: %s %v", name, got.InputDigest, err)
		}
	}
}

func TestInvalidTask(t *testing.T) {
	for _, change := range []func(*api.TaskSpec){
		func(s *api.TaskSpec) { s.Submitter = " " },
		func(s *api.TaskSpec) { s.DedupeKey = new("") },
		func(s *api.TaskSpec) { s.ExpectedValue = -1 },
		func(s *api.TaskSpec) { s.EstimatedDurationMS = new(int64(0)) },
		func(s *api.TaskSpec) { s.EstimatedUsage = api.ResourceVector{"worker_ms": -1} },
		func(s *api.TaskSpec) { s.EligibleAt = time.Time{} },
		func(s *api.TaskSpec) { s.DueAt = new(time.Time) },
		func(s *api.TaskSpec) { s.ExpiresAt = new(time.Time) },
		func(s *api.TaskSpec) { s.ExpiresAt = &s.EligibleAt },
		func(s *api.TaskSpec) { s.ExpiresAt = new(s.EligibleAt.Add(time.Nanosecond)) },
		func(s *api.TaskSpec) { s.Payload = nil },
		func(s *api.TaskSpec) { s.Payload = json.RawMessage("null") },
		func(s *api.TaskSpec) { s.Payload = json.RawMessage("{} {}") },
	} {
		s := exampleSpec()
		change(&s)
		if _, err := PrepareTask(s); err == nil {
			t.Errorf("accepted %+v", s)
		}
	}
}

func TestTaskPayloadCompatibility(t *testing.T) {
	s := exampleSpec()
	for _, raw := range []string{
		`{"x":1,"x":2}`, `[{"x":1,"\u0078":2}]`, `{"x":"\u0000"}`,
		`{"\u0000":1}`, `"\ud83d"`, `"\ude00"`, `"\ud83d\u0041"`,
	} {
		s.Payload = json.RawMessage(raw)
		if _, err := PrepareTask(s); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, raw := range []string{
		`{"x":[{"x":1},{"x":2},null]}`, `"\\u0000"`, `"\ud83d\ude00"`, `"\ufffd"`,
	} {
		s.Payload = json.RawMessage(raw)
		if _, err := PrepareTask(s); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}
}
