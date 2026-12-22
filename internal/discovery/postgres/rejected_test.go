package postgres_test

import (
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestRejectedRetryCanBeManuallyRescheduledWithNewKey(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{{
		ProjectID: 1,
		Outcome:   d.OutcomeUnknown,
	}})
	core.feedback = d.Rejected
	steps(t, e, clock.Add(2*time.Second))
	if _, err := store.DB.Exec(`UPDATE discovery.pending_ids SET next_check_at=$1`, clock.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	core.feedback = d.Accepted
	steps(t, e, clock.Add(4*time.Second))
	if len(core.tasks) != 2 {
		t.Fatalf("manual recovery did not create new work: %d", len(core.tasks))
	}
}
