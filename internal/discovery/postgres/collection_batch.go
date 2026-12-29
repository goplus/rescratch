package postgres

import (
	"context"
	"encoding/json"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

type savedCollection struct {
	Event    d.EventID
	Task     d.TaskID
	Target   d.TargetID
	Project  d.ProjectID
	At       time.Time
	Next     *time.Time
	State    collectionState
	Facts    collectionFacts
	Version  d.VersionID
	Usage    *usageJSON
	Duration *d.Milliseconds
	Sample   *d.Usage
	SampleMS *d.Milliseconds
}

// 只合并完整归档和首次评论覆盖。补偿、缺件及需要历史增长率的增量评论走原流程。
func (s *Store) ApplyCollections(ctx context.Context, events []d.InboxEvent, results []*d.CollectionResult, now time.Time) error {
	if len(events) == 0 || len(events) != len(results) {
		return d.ErrConflict
	}
	g := events[0].Group
	positions := make(map[d.EventID]int)
	var ids []string
	for i, e := range events {
		r := results[i]
		if e.Group != g || e.TaskStatus != d.TaskSucceeded || e.Facts.OccurredAt.IsZero() || r == nil || r.Receipt == nil || *r.Receipt == "" || r.Recovery != nil || r.Repair != nil || r.AvatarUserID != 0 {
			continue
		}
		switch g {
		case d.GroupArchive:
			if r.Comments != nil || r.Archive == nil || !r.Archive.Complete || len(r.Archive.Missing) != 0 || !r.Archive.Version.Valid() {
				continue
			}
		case d.GroupComments:
			if r.Archive != nil || r.Comments == nil {
				continue
			}
		default:
			return d.ErrStaleCandidate
		}
		positions[e.ID] = i
		ids = append(ids, string(e.ID))
	}
	if len(ids) < 2 {
		return d.ErrStaleCandidate
	}
	tx, unlock, err := s.beginWrite(ctx, g == d.GroupArchive)
	if err != nil {
		return err
	}
	defer unlock()
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT i.event_id,i.task_id,i.result_ref,i.task_status,i.facts,i.received_at,i.processed_at,
 t.target_id,t.project_id,coalesce(t.checkpoint,'{}'),s.spec
 FROM discovery.inbox i JOIN discovery.submissions s USING(task_id) JOIN discovery.targets t USING(target_id)
 WHERE i.event_id=ANY($1) AND i.processed_at IS NULL AND NOT i.conflicting
 AND s.applied_at IS NULL AND s.generation=t.generation AND s.spec->>'group'=$2
 AND NOT EXISTS(SELECT FROM discovery.inbox c WHERE c.task_id=i.task_id AND c.conflicting)
 ORDER BY t.target_id FOR UPDATE OF t,s,i`, pq.Array(ids), g)
	if err != nil {
		return err
	}
	defer rows.Close()
	var data []savedCollection
	handled := make([]bool, len(events))
	for rows.Next() {
		var row savedCollection
		var state, spec []byte
		stored, _, err := readEvent(rows, &row.Target, &row.Project, &state, &spec)
		if err != nil {
			return err
		}
		i := positions[stored.ID]
		event, r := events[i], results[i]
		if !sameEvent(stored, event) || row.Project != r.ProjectID || len(data) > 0 && row.Target == data[len(data)-1].Target {
			return d.ErrStaleCandidate
		}
		if err = json.Unmarshal(state, &row.State); err != nil {
			return err
		}
		task, err := decodeSpec(spec)
		if err != nil {
			return err
		}
		row.Event, row.Task, row.At = event.ID, event.TaskID, event.Facts.OccurredAt
		row.Facts = collectionFacts{Result: r, Success: new(true)}
		row.Duration = event.Facts.ActualDurationMS
		row.Sample, row.SampleMS = event.Facts.ActualUsage, row.Duration
		if row.Sample != nil {
			u := usageOut(*row.Sample)
			row.Usage = &u
		}
		if event.Measured != nil {
			row.Sample, row.SampleMS = &event.Measured.Usage, &event.Measured.Duration
		}
		switch p := task.Payload.(type) {
		case d.ArchivePayload:
			if g != d.GroupArchive || p.VersionKey != d.VersionKey("obs:"+row.State.Observation) {
				continue
			}
			row.Version = r.Archive.Version
		case d.CommentsPayload:
			if g != d.GroupComments {
				continue
			}
			c := row.State.Comments
			if c == nil {
				c = &d.CommentsCheckpoint{Stream: d.RootComments, PageNo: 1}
			}
			if c.CoveredAt != nil {
				continue
			}
			updated, err := c.Advance(*r.Comments)
			if err != nil {
				continue
			}
			row.State.Comments = &updated
			row.Facts.PageAdded = r.Comments.Added
			row.Next = &now
			if updated.Finished {
				row.Facts.To = updated.CoveredAt
				row.Facts.Added = c.AddedSoFar + r.Comments.Added
				due := updated.CoveredAt.Add(d.CommentInterval(0, 0))
				row.Next = &due
			}
		default:
			continue
		}
		handled[i] = true
		data = append(data, row)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(data) < 2 {
		return d.ErrStaleCandidate
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if g == d.GroupArchive {
		var n int
		err = tx.QueryRowContext(ctx, completeVersionsSQL+` SELECT count(*) FROM versions`, string(raw), d.TaskArchive, d.TaskRepair).Scan(&n)
		if err != nil {
			return err
		}
		if n != len(data) {
			return d.ErrStaleCandidate
		}
	}
	_, err = tx.ExecContext(ctx, settleSavedSQL, string(raw), now, g)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	unlock()
	for i, e := range events {
		if !handled[i] {
			if err = s.ApplyCollection(ctx, e, results[i], now); err != nil {
				return err
			}
		}
	}
	return nil
}

const settleSavedSQL = `WITH v AS MATERIALIZED (
SELECT * FROM jsonb_to_recordset($1) x("Event" text,"Task" text,"Target" bigint,"Project" bigint,"At" timestamptz,
 "Next" timestamptz,"State" jsonb,"Facts" jsonb,"Usage" jsonb,"Duration" bigint,"Sample" jsonb,"SampleMS" bigint)),
 targets AS (UPDATE discovery.targets t SET checkpoint="State",status=CASE WHEN "Next" IS NULL THEN 'done' ELSE 'active' END,
 next_check_at="Next",recovery_ref=NULL,retry_round=0,last_success_at="At" FROM v WHERE t.target_id="Target"),
 settled AS (UPDATE discovery.submissions s SET outcome='saved',actual_usage="Usage",actual_duration_ms="Duration",applied_at=$2
 FROM v WHERE s.task_id="Task" RETURNING s.task_id,s.estimate->'inputs' AS inputs),
 samples AS (INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,save_only,objects,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
 SELECT "Task",$3,CASE WHEN (inputs->>'SaveOnly')::boolean THEN 'save' ELSE 'fetch' END,(inputs->>'SaveOnly')::boolean,1,"At",$2,
 ("Sample"->>'DownloadBytes')::bigint,("Sample"->>'UploadBytes')::bigint,("Sample"->>'WorkerMS')::bigint,"SampleMS",true
 FROM v JOIN settled ON task_id="Task" WHERE "Sample" IS NOT NULL),
 facts AS (INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,save_only,extension,reason,round,page,confirmed,success_count,total,saved,added,page_added,growth,to_at,succeeded)
 SELECT "Task",$3,"Project","At",$2,(inputs->>'Incremental')::boolean,(inputs->>'SaveOnly')::boolean,inputs->>'Extension',inputs->>'Reason',
 (inputs->>'Round')::int,(inputs->>'Page')::bigint,(inputs->>'Confirmed')::bigint,(inputs->>'Success')::bigint,(inputs->>'Total')::bigint,
 (inputs->>'Saved')::bigint,("Facts"->>'Added')::bigint,("Facts"->>'PageAdded')::bigint,(inputs->>'Growth')::bigint,("Facts"->>'To')::timestamptz,true
 FROM v JOIN settled ON task_id="Task")
 UPDATE discovery.inbox i SET processed_at=$2,result_at="At",facts=jsonb_set(i.facts,'{collection}',"Facts"),has_confirmed=true,all_resolved=true
 FROM v WHERE i.event_id="Event"`

const completeVersionsSQL = `WITH v AS (SELECT * FROM jsonb_to_recordset($1) x("Target" bigint,"Project" bigint,"Version" text,"At" timestamptz)),
 versions AS (INSERT INTO discovery.targets AS t(project_id,task_type,item_key,applied_version_id,status,last_success_at,last_observed_at)
 SELECT "Project",$2,'sha256:'||"Version","Version",'done',"At","At" FROM v
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status='done',applied_version_id=excluded.applied_version_id,
 last_success_at=excluded.last_success_at,last_observed_at=excluded.last_observed_at
 WHERE t.last_observed_at<excluded.last_observed_at RETURNING project_id,applied_version_id), repairs AS (
 UPDATE discovery.targets t SET status='done',next_check_at=NULL,recovery_ref=NULL,retry_round=0,generation=generation+1
 FROM versions v WHERE t.project_id=v.project_id AND t.task_type=$3 AND t.checkpoint->>'Version'=v.applied_version_id
 AND t.checkpoint->>'Asset' IS NOT NULL AND t.status<>'done')`
