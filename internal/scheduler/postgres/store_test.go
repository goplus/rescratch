package postgres

import (
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func seeded(t testing.TB) (*sql.DB, scheduler.SiteConfig) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	loaded, err := config.LoadScheduler("../../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := siteconfig.FromConfig(loaded)
	if err := Bootstrap(t.Context(), db, cfg); err != nil {
		t.Fatal(err)
	}
	return db, cfg
}

func TestBootstrapPreservesState(t *testing.T) {
	db, cfg := seeded(t)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `
        UPDATE scheduler.scheduling_groups SET fairness_reserved_usage=45,weight=7 WHERE id='scratch-discovery';
        UPDATE scheduler.resource_pools SET reserved=10,consumed=300 WHERE id='scratch-daily';
        UPDATE scheduler.scheduler_state SET emergency_credit=6,normal_dispatch_count=8;`); err != nil {
		t.Fatal(err)
	}
	cfg.FairnessWindow = time.Hour
	extra := cfg.SchedulingGroups[0]
	extra.ID = "new-group"
	cfg.SchedulingGroups = append(cfg.SchedulingGroups, extra)
	if err := Bootstrap(ctx, db, cfg); err != nil {
		t.Fatal(err)
	}
	s := Store{DB: db}
	g, err := s.Group(ctx, "scratch-discovery")
	if err != nil || g.Weight != 7 || g.FairnessReservedUsage != 45 || g.BillingResource != "slot_ms" ||
		g.QueueCapacity == nil || *g.QueueCapacity != 1000 || g.AgingAfterMS != 60000 || !g.Enabled {
		t.Fatal(g, err)
	}
	added, err := s.Group(ctx, extra.ID)
	if err != nil || added.FairnessWindowMS == nil || *added.FairnessWindowMS != 86400000 ||
		!added.FairnessWindowStartedAt.Equal(g.FairnessWindowStartedAt) || added.FairnessReservedUsage != 0 {
		t.Fatal(added, err)
	}
	p, err := s.Pool(ctx, "scratch-daily")
	if err != nil || p.Reserved != 10 || p.Consumed != 300 || p.WindowMS == nil || *p.WindowMS != 86400000 {
		t.Fatal(p, err)
	}
	rate, err := s.Pool(ctx, "scratch-rps")
	if err != nil || rate.WindowMS != nil || rate.Capacity != 250 || rate.Name != rate.ID {
		t.Fatal(rate, err)
	}
	var ok bool
	err = db.QueryRowContext(ctx, `SELECT emergency_credit=6 AND normal_dispatch_count=8 AND emergency_ratio=0.05
        AND estimator_alpha=0.2 AND ratio_min=0.25 AND ratio_max=4
        FROM scheduler.scheduler_state WHERE scope_id='default'`).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	cfg.ResourcePools[0].Capacity = -1
	if err := Bootstrap(ctx, db, cfg); err == nil {
		t.Fatal("accepted invalid configuration")
	}
}

func TestBootstrapInitialCredit(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	loaded, err := config.LoadScheduler("../../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := siteconfig.FromConfig(loaded)
	cfg.EmergencyCredit = 0
	cfg.EmergencyCreditLimit = 5
	cfg.UrgentSlackMS = 250
	cfg.EmergencyRatio = 0.1
	ctx := t.Context()
	if err := Bootstrap(ctx, db, cfg); err != nil {
		t.Fatal(err)
	}
	var ok bool
	err = db.QueryRowContext(ctx, `SELECT emergency_credit=0 AND emergency_credit_limit=5
		AND urgent_slack_ms=250 AND emergency_ratio=0.1 FROM scheduler.scheduler_state WHERE scope_id='default'`).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func TestTaskConcurrentReplay(t *testing.T) {
	db, _ := seeded(t)
	ctx := t.Context()
	s := Store{DB: db}
	spec := api.TaskSpec{
		Submitter:           "site",
		WorkKey:             "scan-1",
		DedupeKey:           new("batch-1"),
		Group:               "scratch-discovery",
		TaskType:            "scratch.project.metadata.v1",
		Payload:             json.RawMessage(`{"start":9007199254740993,"size":10}`),
		ExpectedValue:       10,
		EstimatedUsage:      api.ResourceVector{api.HTTPRequests: 10, api.UploadBytes: 0},
		EstimatedDurationMS: new(int64(2000)),
		EligibleAt:          time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC),
	}
	spec.DueAt = new(spec.EligibleAt.Add(time.Minute))
	spec.ExpiresAt = new(spec.EligibleAt.Add(time.Hour))
	const clients = 12
	refs := make([]api.TaskRef, clients)
	errs := make([]error, clients)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range clients {
		wg.Go(func() {
			<-start
			refs[i], errs[i] = s.RegisterTask(ctx, spec)
		})
	}
	close(start)
	wg.Wait()
	created := 0
	for i, ref := range refs {
		if errs[i] != nil || ref.TaskID == "" || ref.TaskID != refs[0].TaskID || ref.WorkKey != spec.WorkKey {
			t.Fatal(i, ref, errs[i])
		}
		if !ref.Reused {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created %d tasks", created)
	}
	replay := spec
	replay.Payload = json.RawMessage(`{"size": 10, "start":9007199254740993}`)
	replay.ExpectedValue = 100
	replay.EstimatedUsage = nil
	replay.EstimatedDurationMS = nil
	ref, err := s.RegisterTask(ctx, replay)
	if err != nil || !ref.Reused || ref.TaskID != refs[0].TaskID {
		t.Fatal(ref, err)
	}
	got, err := s.Task(ctx, ref.TaskID)
	if err != nil || got.ID != ref.TaskID {
		t.Fatal(got.ID, err)
	}
	restored, err := scheduler.PrepareTask(got.Spec)
	if err != nil || got.InputDigest != restored.InputDigest || got.Status != api.TaskQueued || got.Spec.ExpectedValue != 10 ||
		got.Spec.EstimatedDurationMS == nil || *got.Spec.EstimatedDurationMS != 2000 || !reflect.DeepEqual(got.Spec.EstimatedUsage, spec.EstimatedUsage) {
		t.Fatal(got, err)
	}
	if retry, err := s.RegisterTask(ctx, got.Spec); err != nil || !retry.Reused || retry.TaskID != ref.TaskID {
		t.Fatal(retry, err)
	}
	replay.Payload = json.RawMessage(`{"start":9007199254740992,"size":10}`)
	if _, err := s.RegisterTask(ctx, replay); !errors.Is(err, scheduler.ErrInputConflict) {
		t.Fatal(err)
	}
	replay.Submitter = "other"
	replay.DedupeKey = nil
	other, err := s.RegisterTask(ctx, replay)
	if err != nil || other.Reused || other.TaskID == ref.TaskID {
		t.Fatal(other, err)
	}
	replay.WorkKey = "invalid"
	replay.Payload = json.RawMessage(`{"p":{"x":1,"x":2}}`)
	if _, err := s.RegisterTask(ctx, replay); err == nil {
		t.Fatal("accepted ambiguous input")
	}
	replay.Payload = nil
	if _, err := s.RegisterTask(ctx, replay); err == nil {
		t.Fatal("accepted missing input")
	}
}

func TestExecutorPersistence(t *testing.T) {
	db, _ := seeded(t)
	ctx := t.Context()
	s := Store{DB: db}
	e := scheduler.Executor{
		ID:             "n1",
		Name:           "node",
		Endpoint:       "http://127.0.0.1:9000",
		MaxConcurrency: 4,
		TaskTypes:      []string{"scratch.project.metadata.v1"},
		Enabled:        true,
	}
	if err := s.InsertExecutor(ctx, e); err != nil {
		t.Fatal(err)
	}
	idle, err := s.Executor(ctx, e.ID)
	if err != nil || idle.LatestSnapshot != nil || idle.LastHeartbeatAt != nil || len(idle.ResourcePoolIDs) != 0 {
		t.Fatal(idle, err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	e.ID = "n2"
	e.ResourcePoolIDs = []string{"scratch-rps"}
	e.SessionID = new("session-1")
	e.LastHeartbeatAt = &now
	e.LatestSnapshot = &api.ExecutorSnapshot{
		ExecutorID:     e.ID,
		SessionID:      *e.SessionID,
		Sequence:       42,
		State:          "ready",
		Capacity:       api.ExecutorResources{Slots: new(int64(4))},
		Used:           api.ExecutorResources{Slots: new(int64(2))},
		SampledAt:      now,
		SampleWindowMS: 1000,
	}
	if err := s.InsertExecutor(ctx, e); err != nil {
		t.Fatal(err)
	}
	got, err := s.Executor(ctx, e.ID)
	if err != nil || !reflect.DeepEqual(got.LatestSnapshot, e.LatestSnapshot) || !reflect.DeepEqual(got.TaskTypes, e.TaskTypes) ||
		!reflect.DeepEqual(got.ResourcePoolIDs, e.ResourcePoolIDs) || !got.LastHeartbeatAt.Equal(now) || !got.Enabled {
		t.Fatal(got, err)
	}
	e.ID = "n3"
	if err := s.InsertExecutor(ctx, e); err == nil {
		t.Fatal("accepted a different node's snapshot")
	}
	if _, err := s.Executor(ctx, e.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
}
