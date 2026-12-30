package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

type Postgres struct {
	DB     *sql.DB
	audits *auditQueue
}

func (p Postgres) Audit(ctx context.Context, a upstream.RequestAttempt) error {
	if stats, _ := ctx.Value(archiveTimingKey{}).(*archiveTiming); stats != nil {
		stats.add("upstream_request", time.Duration(a.DurationMS)*time.Millisecond)
		if a.FirstByteMS != nil {
			stats.add("first_byte", time.Duration(*a.FirstByteMS)*time.Millisecond)
		}
		defer archiveTimer(ctx, "request_audit")()
	}
	var err error
	if p.audits == nil {
		err = insertAttempts(ctx, p.DB, []upstream.RequestAttempt{a})
	} else {
		err = p.audits.write(ctx, a)
	}
	if m, _ := ctx.Value(meterKey{}).(*meter); err == nil && m != nil {
		m.requests.Add(1)
		if a.ResponseBytes != nil {
			m.download.Add(*a.ResponseBytes)
		}
	}
	return err
}

func (p Postgres) RecordThrottle(ctx context.Context, run uuid.UUID, event upstream.ControlEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs
		SET throttle_count=throttle_count+1, control_events=control_events || jsonb_build_array($2::jsonb)
		WHERE run_id=$1`, run, string(data))
	return err
}
