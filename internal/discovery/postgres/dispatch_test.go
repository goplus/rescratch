package postgres_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type memberReader struct{ results []d.ItemResult }

func (r memberReader) ReadResult(_ context.Context, ref d.ResultRef, _ *d.Cursor, _ int) (d.ResultPage, error) {
	return d.ResultPage{TaskID: d.TaskID(ref), Version: 1, Results: r.results}, nil
}

func TestDispatchCommentsRecovery(t *testing.T) {
	for _, status := range []d.TerminalStatus{d.TaskSucceeded, d.TaskFailed} {
		t.Run(string(status), func(t *testing.T) { checkCommentsRecovery(t, status) })
	}
}
func checkCommentsRecovery(t *testing.T, status d.TerminalStatus) {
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
	header, err := store.SubmissionForTask(t.Context(), d.TaskID(spec.WorkKey))
	if err != nil || header == nil || len(header.Spec.Payload.(d.BatchPayload).Members) != 3 || *header.Spec.EstimatedUsage.HTTPRequests != *spec.EstimatedUsage.HTTPRequests {
		t.Fatal(header, err)
	}
	keys, err := store.MissingReceipts(t.Context(), clock.Add(time.Minute), nil, 100)
	if err != nil || len(keys) != 2 {
		t.Fatal(keys, err)
	}
	for _, key := range keys {
		if strings.HasPrefix(string(key.TaskID), "member/") {
			t.Fatal(key)
		}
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
	core.events[len(core.events)-1].TaskStatus = status
	if status == d.TaskFailed {
		core.events[len(core.events)-1].Facts.ErrorCode = ptr(d.ErrorCode("PUBLICATION_PENDING"))
	}
	e.Results = reader
	e.Settings.Enabled = false
	steps(t, e, clock.Add(time.Minute))
	dupe := core.events[0]
	dupe.ID = "duplicate"
	core.events = append(core.events, dupe)
	steps(t, e, clock.Add(2*time.Minute))
	var saved, failed int
	if err = store.DB.QueryRow(`SELECT count(*) filter(where outcome='saved'),count(*) filter(where outcome='unknown') FROM discovery.submissions WHERE batch_key IS NOT NULL`).Scan(&saved, &failed); err != nil || saved != 2 || failed != 1 {
		t.Fatal(saved, failed, err)
	}
	var successes int
	if err = store.DB.QueryRow("SELECT count(*) FROM discovery.collection_facts WHERE succeeded").Scan(&successes); err != nil || successes != 2 {
		t.Fatal(successes, err)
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

func TestDispatchFullRangeAndRescanHistory(t *testing.T) {
	s, core, e := setup(t, 1_400_000_000)
	e.Settings.BatchSize = 2000
	steps(t, e, clock)
	first := outstanding(t, core, d.GroupDiscovery)
	bounds := first.Payload.(d.MetadataPayload).Range
	var count int
	if err := s.DB.QueryRow("SELECT count(*) FROM discovery.scan_ranges").Scan(&count); err != nil || count != 1 || bounds.High != 1400000000 || bounds.Low != 1399998001 {
		t.Fatal(count, bounds, err)
	}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.Settings.Enabled = false
	var results []d.MetadataResult
	for i := range 2000 {
		at := clock.Add(time.Duration(i) * time.Millisecond)
		results = append(results, d.MetadataResult{ProjectID: bounds.Low + d.ProjectID(i), ObservedAt: &at, Outcome: d.OutcomeInaccessible})
	}
	complete(core, first.WorkKey, results)
	e.Results = pageResults{results}
	steps(t, e, clock.Add(time.Minute))
	var due time.Time
	if err := s.DB.QueryRow("SELECT count(*),max(next_check_at) FROM discovery.pending_ids").Scan(&count, &due); err != nil || count != 1 || !due.Equal(results[1999].ObservedAt.Add(7*day)) {
		t.Fatal(count, due, err)
	}
	if early, err := s.FollowCandidate(t.Context(), d.GroupRescan, 2000, due.Add(-time.Microsecond), true); err != nil || early != nil {
		t.Fatal(early, err)
	}
	e.Settings.Enabled = true
	e.Results = core
	e.Settings.BatchLimits = map[d.Group]int{d.GroupRescan: 2}
	steps(t, e, due)
	scan := outstanding(t, core, d.GroupRescan)
	ids := scan.Payload.(d.MetadataPayload).ProjectIDs
	if len(ids) != 2 || ids[0] != bounds.Low || ids[1] != bounds.Low+1 {
		t.Fatal(ids)
	}
	finish(core, scan, due, d.MetadataResult{ProjectID: ids[0], Outcome: d.OutcomeInaccessible, ObservedAt: &due}, d.MetadataResult{ProjectID: ids[1], Outcome: d.OutcomeUnknown})
	e.Settings.Enabled = false
	steps(t, e, due.Add(time.Second))
	for i, id := range ids {
		var since time.Time
		if err := s.DB.QueryRow("SELECT inaccessible_since FROM discovery.pending_ids WHERE members @> $1::bigint", id).Scan(&since); err != nil || !since.Equal(*results[i].ObservedAt) {
			t.Fatal(id, since, err)
		}
	}
	t.Log("14 亿范围登记 1 行，2,000 个不同时间的不可访问结果合成 1 个待复扫集合，拆批历史一致")
}

func TestDispatchArchiveQueueAndReject(t *testing.T) {
	s, e, now := archiveChecks(t, 4)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
	e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 3}
	core := e.Core.(*fakeCore)
	core.feedback = d.QueueFull
	steps(t, e, now)
	b, err := s.OpenBatch(t.Context(), d.GroupArchive, false, now)
	if err != nil || b == nil || !b.Sealed || b.RetryAt == nil || len(b.Members) != 3 {
		t.Fatal(b, err)
	}
	core.feedback = d.Rejected
	e.Settings.BatchLimits = nil
	steps(t, e, now.Add(time.Hour*24*30))
	var n int
	if err = s.DB.QueryRow("SELECT count(*) FROM discovery.submissions WHERE batch_key=$1 AND outcome='rejected' AND rejection_reason='unauthorized'", b.Key).Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}

type pageResults struct{ data []d.MetadataResult }

func (r pageResults) ReadResult(_ context.Context, ref d.ResultRef, cursor *d.Cursor, limit int) (d.ResultPage, error) {
	start := 0
	if cursor != nil {
		start, _ = strconv.Atoi(string(*cursor))
	}
	end := min(start+limit, len(r.data))
	page := d.ResultPage{TaskID: d.TaskID(ref), Version: 1, Items: r.data[start:end]}
	if end < len(r.data) {
		page.NextCursor = ptr(d.Cursor(strconv.Itoa(end)))
	}
	return page, nil
}

func TestDispatchThousandRefresh(t *testing.T) {
	s, core, e := setup(t, 1)
	steps(t, e, clock)
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,last_success_at) SELECT id,$1,'','active',$2,$3 FROM generate_series(1,1000) id`, d.TaskMetadata, clock, clock.Add(-day))
	if err := s.StartEstimates(t.Context(), clock); err != nil {
		t.Fatal(err)
	}
	defer s.Estimates.Close()
	e.Settings.BatchLimits = map[d.Group]int{d.GroupRefresh: 1000}
	start := time.Now()
	steps(t, e, clock)
	elapsed := time.Since(start)
	spec := outstanding(t, core, d.GroupRefresh)
	if len(spec.Payload.(d.MetadataPayload).ProjectIDs) != 1000 {
		t.Fatal("未达到复访粒度")
	}
	results := make([]d.MetadataResult, 1000)
	for i := range results {
		item := saved(d.ProjectID(i+1), clock)
		if i < 8 {
			item = d.MetadataResult{ProjectID: item.ProjectID, Outcome: d.OutcomeUnknown}
		}
		if i >= 8 && i < 10 {
			item.Outcome = d.OutcomeSaveFailed
			item.ReceiptRef = nil
			item.IndexedNew = nil
			item.Snapshot = nil
			item.ErrorCode = ptr(d.ErrorCode("WRITE_ERROR"))
			item.RecoveryRef = ptr(d.RecoveryRef(fmt.Sprint(i)))
		}
		item.Measured = &d.ItemUsage{Duration: 10, Usage: d.Usage{HTTPRequests: ptr(d.RequestCount(1)), UploadBytes: ptr(d.ByteCount(90)), DownloadBytes: ptr(d.ByteCount(500)), WorkerMS: ptr(d.Milliseconds(10))}}
		results[999-i] = item
	}
	complete(core, spec.WorkKey, results)
	e.Results = pageResults{results}
	e.Settings.Enabled = false
	start = time.Now()
	steps(t, e, clock.Add(time.Minute))
	apply := time.Since(start)
	var savedCount, missing, ref, samples int
	err := s.DB.QueryRow(`SELECT count(*) FILTER(WHERE outcome='saved'),count(*) FILTER(WHERE outcome='unknown'),count(*) FILTER(WHERE outcome='save_failed'),count(u.task_id)
 FROM discovery.submissions s LEFT JOIN discovery.usage_samples u USING(task_id) WHERE batch_key=$1`, spec.WorkKey).Scan(&savedCount, &missing, &ref, &samples)
	if err != nil || savedCount != 990 || missing != 8 || ref != 2 || samples != 1000 {
		t.Fatal(savedCount, missing, ref, samples, err)
	}
	var ready, recovery int
	if err = s.DB.QueryRow(`SELECT count(*) FILTER (WHERE project_id<=8 AND recovery_ref IS NULL),count(*) FILTER (WHERE project_id BETWEEN 9 AND 10 AND recovery_ref=(project_id-1)::text)
 FROM discovery.targets WHERE task_type=$1 AND next_check_at IS NOT NULL AND status='blocked'`, d.TaskMetadata).Scan(&ready, &recovery); err != nil || ready != 8 || recovery != 2 {
		t.Fatal(ready, recovery, err)
	}
	e.Settings.Enabled = true
	e.Results = core
	for range 3 {
		steps(t, e, clock.Add(2*time.Minute))
	}
	retried := map[d.ProjectID]bool{}
	for key, task := range core.tasks {
		if task.Group != d.GroupRefresh || key == spec.WorkKey {
			continue
		}
		payload := task.Payload.(d.MetadataPayload)
		for _, id := range payload.ProjectIDs {
			if retried[id] || id > 10 || (payload.RecoveryRef != nil) != (id > 8) || payload.RecoveryRef != nil && len(payload.ProjectIDs) != 1 {
				t.Fatal(payload)
			}
			retried[id] = true
		}
	}
	if len(retried) != 10 {
		t.Fatal(retried)
	}
	t.Logf("隔离库 1000 个复访目标 1 张任务，组批 %v，10 页乱序回执应用 %v，成功 %d、重取 %d、补存 %d", elapsed, apply, savedCount, missing, ref)
}

func TestDispatchSeparateAvatar(t *testing.T) {
	s, core, e := setup(t, 1)
	steps(t, e, clock)
	e.Settings.Track = []d.TaskType{d.TaskArchive}
	e.Settings.BatchLimits = map[d.Group]int{d.GroupRepair: 64}
	e.Defaults = collectionClient{Store: s}
	for i := 1; i <= 2; i++ {
		execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,checkpoint) VALUES ($1,$2,$3,'active',$4,$5)`, i, d.TaskRepair, fmt.Sprintf("avatar:%d", i), clock, fmt.Sprintf(`{"Avatar":{"ProjectID":%d,"UserID":%d,"Username":"author"}}`, i, i))
	}
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,checkpoint) VALUES (3,$1,'asset','active',$2,$3)`, d.TaskRepair, clock, fmt.Sprintf(`{"Asset":"%s","Version":"%s","Round":1,"Reason":"missing"}`, fixtureAsset, strings.Repeat("a", 64)))
	steps(t, e, clock)
	steps(t, e, clock)
	n := 0
	for _, spec := range core.tasks {
		if spec.Group != d.GroupRepair {
			continue
		}
		n++
		payload := spec.Payload.(d.BatchPayload)
		switch payload.Members[0].Payload.(type) {
		case d.AvatarPayload:
			if len(payload.Members) != 2 {
				t.Fatal(payload)
			}
		case d.RepairPayload:
			if len(payload.Members) != 1 {
				t.Fatal(payload)
			}
		default:
			t.Fatal(payload)
		}
	}
	if n != 2 {
		t.Fatal(n)
	}
}

func TestDispatchResumesUnsealedAndDropsStaleRetry(t *testing.T) {
	s, e, now := archiveChecks(t, 3)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
	e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 3}
	b, err := s.OpenBatch(t.Context(), d.GroupArchive, true, now)
	if err != nil || b == nil {
		t.Fatal(b, err)
	}
	m, _, err := s.StageBatch(b).ClaimCollection(t.Context(), d.GroupArchive, now, e.Settings.Collection, e.Defaults)
	if err != nil || m == nil {
		t.Fatal(m, err)
	}
	if err = e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	core := e.Core.(*fakeCore)
	core.feedback = d.QueueFull
	steps(t, e, now)
	pending, err := s.OpenBatch(t.Context(), d.GroupArchive, false, now)
	if err != nil || pending == nil || pending.Key != b.Key || !pending.Sealed || len(pending.Members) != 1 || pending.Members[0].WorkKey != m.WorkKey {
		t.Fatal(pending, err)
	}
	if ok, err := s.PrepareBatch(t.Context(), b.Key, clock); err != nil || ok {
		t.Fatal(ok, err)
	}
	execCheck(t, s, "UPDATE discovery.targets SET generation=generation+1 WHERE target_id=$1", m.Target.TargetID)
	if ok, err := s.PrepareBatch(t.Context(), b.Key, clock.Add(time.Hour)); err != nil || ok {
		t.Fatal(ok, err)
	}
	core.feedback = d.Accepted
	steps(t, e, now.Add(time.Hour))
	got := outstanding(t, core, d.GroupArchive)
	if got.WorkKey == b.Key || len(got.Payload.(d.BatchPayload).Members) != 3 {
		t.Fatal(got)
	}
}

func TestDispatchArchiveAlreadyPresent(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) {
		return &d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), Complete: true}, nil
	}
	e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 3}
	if progress, err := e.Step(t.Context(), now); err != nil || !progress {
		t.Fatal(progress, err)
	}
	var n int
	if err := s.DB.QueryRow("SELECT count(*) FROM discovery.dispatch_batches").Scan(&n); err != nil || n != 0 || len(e.Core.(*fakeCore).tasks) != 0 {
		t.Fatal(n, err)
	}
}

func TestDispatchCompleteArchive(t *testing.T) {
	s, e, now := archiveChecks(t, 3)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
	e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 3}
	core := e.Core.(*fakeCore)
	steps(t, e, now)
	spec := outstanding(t, core, d.GroupArchive)
	var reader memberReader
	for _, m := range spec.Payload.(d.BatchPayload).Members {
		id := m.Payload.(d.ArchivePayload).ProjectID
		reader.results = append(reader.results, d.ItemResult{Key: m.WorkKey, ProjectID: id, Measured: &d.ItemUsage{Usage: d.Usage{DownloadBytes: ptr(d.ByteCount(13)), HTTPRequests: ptr(d.RequestCount(1)), UploadBytes: ptr(d.ByteCount(2)), WorkerMS: ptr(d.Milliseconds(3))}, Duration: 5},
			Result: &d.CollectionResult{ProjectID: id, Receipt: ptr(d.ReceiptRef("ok")), Archive: &d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), Complete: id%2 == 0, OnDemand: id%2 != 0}}})
	}
	complete(core, spec.WorkKey, nil)
	e.Results = reader
	e.Settings.Enabled = false
	steps(t, e, now.Add(time.Minute))
	var n int
	if err := s.DB.QueryRow(`SELECT count(*) FROM discovery.collection_facts f JOIN discovery.usage_samples u USING(task_id) JOIN discovery.submissions s USING(task_id)
 JOIN discovery.targets t ON t.project_id=f.project_id AND t.item_key LIKE 'sha256:%' WHERE t.status='done' AND f.succeeded AND u.download_bytes=13 AND u.duration_ms=5 AND s.actual_usage IS NULL`).Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}

func TestDispatchArchiveBatchedLookups(t *testing.T) {
	s, e, now := archiveChecks(t, 128)
	e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 128}
	if err := s.StartEstimates(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	defer s.Estimates.Close()
	var calls int
	s.CurrentArchives = func(ctx context.Context, modified map[d.ProjectID]time.Time) (map[d.ProjectID]*d.ArchiveResult, error) {
		calls++
		if len(modified) != 64 {
			t.Errorf("lookup size %d", len(modified))
		}
		return map[d.ProjectID]*d.ArchiveResult{}, nil
	}
	steps(t, e, now)
	spec := outstanding(t, e.Core.(*fakeCore), d.GroupArchive)
	if calls != 2 || len(spec.Payload.(d.BatchPayload).Members) != 128 {
		t.Fatal(calls, len(spec.Payload.(d.BatchPayload).Members))
	}
}

func TestDispatchArchiveCachedVersions(t *testing.T) {
	for _, hits := range []int{64, 32} {
		t.Run(strconv.Itoa(hits), func(t *testing.T) {
			s, e, now := archiveChecks(t, 64)
			e.Settings.BatchLimits = map[d.Group]int{d.GroupArchive: 128}
			if err := s.StartEstimates(t.Context(), now); err != nil {
				t.Fatal(err)
			}
			defer s.Estimates.Close()
			s.CurrentArchives = func(_ context.Context, modified map[d.ProjectID]time.Time) (map[d.ProjectID]*d.ArchiveResult, error) {
				out := make(map[d.ProjectID]*d.ArchiveResult)
				for id := range modified {
					if int(id) <= hits {
						out[id] = &d.ArchiveResult{Complete: id%2 == 0, OnDemand: id%2 != 0, Version: d.VersionID(strings.Repeat("a", 64))}
					}
				}
				return out, nil
			}
			steps(t, e, now)
			var done, versions, submitted int
			if err := s.DB.QueryRow(`SELECT count(*) FILTER(WHERE item_key='check' AND status='done'),count(*) FILTER(WHERE item_key LIKE 'sha256:%' AND status='done'),(SELECT count(*) FROM discovery.submissions WHERE batch_key IS NOT NULL) FROM discovery.targets`).Scan(&done, &versions, &submitted); err != nil || done != hits || versions != hits || submitted != 64-hits {
				t.Fatal(done, versions, submitted, err)
			}
		})
	}
}
