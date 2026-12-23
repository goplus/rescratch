package schedulerapi

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestExecutorResourcesDistinguishMissingAndZero(t *testing.T) {
	var idle ExecutorResources
	if err := json.Unmarshal([]byte(`{"cpu_millis":0,"memory_bytes":0,"rx_bytes_per_sec":0,"tx_bytes_per_sec":0,"slots":0}`), &idle); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{}`, `{"cpu_millis":null,"memory_bytes":0,"rx_bytes_per_sec":0,"tx_bytes_per_sec":0,"slots":0}`} {
		var incomplete ExecutorResources
		if err := json.Unmarshal([]byte(raw), &incomplete); err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(idle, incomplete) {
			t.Errorf("unknown sample treated as idle: %s", raw)
		}
	}
}

func TestExecutorSnapshotReused(t *testing.T) {
	var h ExecutorSnapshot
	if err := json.Unmarshal([]byte(`{"state":"ready","used":{"cpu_millis":0,"memory_bytes":0,"rx_bytes_per_sec":0,"tx_bytes_per_sec":0,"slots":0}}`), &h); err != nil || !h.Used.Complete() {
		t.Fatal(h, err)
	}
	if err := json.Unmarshal([]byte(`{"state":"ready"}`), &h); err != nil || h.Used.Complete() || h.Used.CPUMillis != nil {
		t.Fatal(h, err)
	}
	for _, raw := range []string{`{}`, `{"state":null}`, `{"state":"created"}`, `{"state":"unknown"}`, `{"state":"expired"}`, `{"state":"invalid"}`} {
		if json.Unmarshal([]byte(raw), &h) == nil || json.Unmarshal([]byte(raw), new(ExecutionReport)) == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, s := range []ExecutorStatus{ExecutorReady, ExecutorBusy, ExecutorDraining, ExecutorUnhealthy} {
		if !s.Valid() {
			t.Fatal(s)
		}
	}
	for _, s := range []AttemptStatus{AttemptAccepted, AttemptRunning, AttemptSucceeded, AttemptFailed, AttemptCancelled} {
		if !s.Reportable() {
			t.Fatal(s)
		}
	}
}
