package postgres_test

import (
	"context"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type memberReader struct{ results []d.ItemResult }

func (r memberReader) ReadResult(_ context.Context, ref d.ResultRef, _ *d.Cursor, _ int) (d.ResultPage, error) {
	return d.ResultPage{TaskID: d.TaskID(ref), Version: 1, Results: r.results}, nil
}

func TestDispatchCommentsRecovery(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	_, err := store.DB.Exec(`INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at) SELECT id,'scratch.comments.page.v1','roots','active',$1 FROM generate_series(1,3) id`, clock)
	if err != nil {
		t.Fatal(err)
	}
	e.Settings.BatchLimits = map[d.Group]int{d.GroupComments: 3}
	e.Settings.Track = []d.TaskType{d.TaskComments}
	e.Settings.Collection = d.CollectionDefaults{InitialMean: 10, SaveRate: .9}
	e.Defaults = collectionClient{Store: store}
	core.lose = true
	if _, err = e.Step(t.Context(), clock); err == nil {
		t.Fatal("expected lost ack")
	}
	steps(t, e, clock)
	var spec d.TaskSpec
	for _, s := range core.tasks {
		if s.Group == d.GroupComments {
			spec = s
		}
	}
	b, ok := spec.Payload.(d.BatchPayload)
	if !ok || len(b.Members) != 3 {
		t.Fatalf("bad batch %+v", spec)
	}
	var reader memberReader
	for i, m := range b.Members {
		p := m.Payload.(d.CommentsPayload)
		item := d.ItemResult{Key: m.WorkKey, ProjectID: p.ProjectID}
		if i == 1 {
			item.ErrorCode = "UNAVAILABLE"
		} else {
			item.Result = &d.CollectionResult{ProjectID: p.ProjectID, Receipt: ptr(d.ReceiptRef("ok")), Comments: &d.CommentPage{SampledAt: clock, Finished: true, Stop: "end"}}
		}
		reader.results = append(reader.results, item)
	}
	complete(core, spec.WorkKey, nil)
	e.Results = reader
	e.Settings.Enabled = false
	steps(t, e, clock.Add(time.Minute))
	steps(t, e, clock.Add(2*time.Minute))
	var saved, failed int
	if err = store.DB.QueryRow(`SELECT count(*) filter(where outcome='saved'),count(*) filter(where outcome='unknown') FROM discovery.submissions WHERE batch_key IS NOT NULL`).Scan(&saved, &failed); err != nil || saved != 2 || failed != 1 {
		t.Fatal(saved, failed, err)
	}
}

func TestDispatchRefresh(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	_, err := store.DB.Exec(`INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,last_success_at) SELECT id,'scratch.project.metadata.v1','','active',$1,$2 FROM generate_series(1,3) id`, clock, clock.Add(-24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	e.Settings.BatchLimits = map[d.Group]int{d.GroupRefresh: 3}
	steps(t, e, clock)
	var spec d.TaskSpec
	for _, s := range core.tasks {
		if s.Group == d.GroupRefresh {
			spec = s
		}
	}
	p, ok := spec.Payload.(d.MetadataPayload)
	if !ok || len(p.ProjectIDs) != 3 {
		t.Fatalf("bad refresh %+v", spec)
	}
	var items []d.MetadataResult
	for _, id := range p.ProjectIDs {
		items = append(items, saved(id, clock))
	}
	complete(core, spec.WorkKey, items)
	e.Settings.Enabled = false
	steps(t, e, clock.Add(time.Minute))
	var n int
	if err = store.DB.QueryRow(`SELECT count(*) FROM discovery.submissions WHERE batch_key IS NOT NULL AND outcome='saved'`).Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}
