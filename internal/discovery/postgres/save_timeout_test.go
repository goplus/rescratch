package postgres_test

import (
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestSaveTimeoutKeepsRecoveryEvidence(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	initial := d.WorkKey("index:v1:1-1:1")
	item := saved(1, clock)
	item.Outcome = d.OutcomeSaveFailed
	item.ReceiptRef = nil
	item.IndexedNew = nil
	item.RecoveryRef = ptr(d.RecoveryRef("reusable-observation"))
	item.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
	complete(core, initial, []d.MetadataResult{item})
	steps(t, e, clock.Add(2*time.Second))
	var retry d.WorkKey
	for key := range core.tasks {
		if key != initial {
			retry = key
		}
	}
	if retry == "" {
		t.Fatal("no recovery task")
	}
	complete(core, retry, []d.MetadataResult{{
		ProjectID: 1,
		Outcome:   d.OutcomeUnknown,
	}})
	steps(t, e, clock.Add(3*time.Second))
	for key, spec := range core.tasks {
		if key == initial || key == retry {
			continue
		}
		payload := spec.Payload.(d.MetadataPayload)
		if payload.RecoveryRef == nil || *payload.RecoveryRef != "reusable-observation" || *spec.EstimatedUsage.HTTPRequests != 0 {
			t.Fatal("save timeout discarded reusable evidence")
		}
	}
	var round int
	if err := store.DB.QueryRow(`SELECT retry_round FROM discovery.pending_ids`).Scan(&round); err != nil || round != 2 {
		t.Fatal(round, err)
	}
}
