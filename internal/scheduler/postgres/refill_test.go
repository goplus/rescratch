package postgres

import (
	"testing"
)

func TestRefillReadyRejectsInvalidWatermarks(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 10, 5, 1, 20, nil); err == nil {
		t.Fatal("invalid watermark accepted")
	}
	if _, err := c.RefillReady(t.Context(), 1, 2, 0, 2, nil); err == nil {
		t.Fatal("invalid batch size accepted")
	}
}

func TestRefillReadySkipsWhenWatermarkIsMet(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 0, 2, 1, 2, nil); err != nil {
		t.Fatal(err)
	}
}

func TestRefillReadyQueuesReservedTask(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "refill-task")
	n, err := c.RefillReady(t.Context(), 0, 1, 1, 2, map[string]string{"node": h.SessionID})
	if err != nil || n != 1 {
		t.Fatalf("refill = %d %v", n, err)
	}
	if got := c.ReadyQueue().Depth(); got != 1 {
		t.Fatalf("ready depth = %d", got)
	}
	var status string
	if err := c.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE work_key='refill-task'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "ready" {
		t.Fatalf("task status = %s", status)
	}
}

func TestActiveSessionsFiltersUnhealthyExecutors(t *testing.T) {
	c, _ := fixture(t)
	ready(t, c)
	sessions, err := c.ActiveSessions(t.Context())
	if err != nil || sessions["node"] == "" {
		t.Fatalf("active sessions = %#v %v", sessions, err)
	}
	if _, err := c.db.ExecContext(t.Context(), `UPDATE scheduler.executors SET last_heartbeat_at=clock_timestamp()-interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	sessions, err = c.ActiveSessions(t.Context())
	if err != nil || len(sessions) != 0 {
		t.Fatalf("stale sessions = %#v %v", sessions, err)
	}
}
