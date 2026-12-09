package synchttp

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
)

var errSubmissionAttempt = errors.New("submission attempt unavailable or does not match")
var submissionErrorCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

const startSubmissionSQL = `
INSERT INTO sync.schedule_submissions AS s
    (requested_by, client_request_id, status, attempt_count, started_at, updated_at, deadline_at)
VALUES ($1, $2, 'submitting', 1, statement_timestamp(), statement_timestamp(), statement_timestamp() + interval '5 minutes')
ON CONFLICT (requested_by, client_request_id) DO UPDATE SET
    attempt_count = s.attempt_count + 1,
    updated_at = greatest(s.updated_at, excluded.updated_at),
    status = CASE WHEN s.status = 'accepted' THEN 'accepted' ELSE 'submitting' END,
    deadline_at = CASE WHEN s.status = 'accepted' THEN NULL ELSE clock_timestamp() + interval '5 minutes' END,
    error_code = NULL,
    prior_uncertain = s.status = 'unknown' OR s.status = 'submitting' AND (s.sent OR s.prior_uncertain),
    sent = false
RETURNING attempt_count`

const sendSubmissionSQL = `
UPDATE sync.schedule_submissions
SET sent = status = 'submitting',
    updated_at = greatest(updated_at, statement_timestamp()),
    deadline_at = CASE WHEN status = 'submitting' AND NOT sent
        THEN statement_timestamp() + interval '1 minute' ELSE deadline_at END
WHERE requested_by = $1 AND client_request_id = $2 AND attempt_count = $3
  AND (status = 'accepted' OR status = 'submitting' AND deadline_at > statement_timestamp())
RETURNING attempt_count`

const finishSubmissionSQL = `
UPDATE sync.schedule_submissions AS s
SET status = CASE WHEN s.status = 'accepted' THEN s.status
                  WHEN $4 = 'failed' AND s.prior_uncertain THEN 'unknown' ELSE $4 END,
    run_id = coalesce(s.run_id, $5),
    error_code = CASE WHEN s.status = 'accepted' OR $4 = 'accepted' THEN NULL
                      WHEN $4 = 'failed' AND s.prior_uncertain THEN 'SYNC_OUTCOME_UNCONFIRMED'
                      ELSE $6 END,
    updated_at = greatest(s.updated_at, statement_timestamp()),
    deadline_at = NULL,
    sent = false,
    prior_uncertain = false
WHERE s.requested_by = $1 AND s.client_request_id = $2 AND s.attempt_count = $3
  AND (s.status IN ('submitting', 'accepted')
       OR (s.status, s.run_id, s.error_code) IS NOT DISTINCT FROM ($4, $5, $6)
       OR s.status = 'unknown' AND s.error_code = 'SYNC_OUTCOME_UNCONFIRMED' AND $4 = 'failed')
  AND ($4 = 'failed' OR s.sent OR s.status IN ('accepted', $4))
  AND ($5::uuid IS NULL OR EXISTS (
      SELECT 1 FROM sync.collection_runs r
      WHERE r.run_id = $5 AND r.requested_by = $1 AND r.client_request_id = $2
  ))
RETURNING attempt_count`

func (s Service) recordSubmission(ctx context.Context, caller string, req api.SubmissionUpdate) (api.SubmissionAttempt, error) {
	var out api.SubmissionAttempt
	if !validLabel(req.ClientRequestID) {
		return out, errInvalid
	}
	id := req.ClientRequestID
	var row *sql.Row
	switch req.Action {
	case api.SubmissionStart, api.SubmissionSend:
		actionOK := req.Action == api.SubmissionStart && req.Attempt == 0 || req.Action == api.SubmissionSend && req.Attempt > 0
		if !actionOK || req.Status != "" || req.RunID != nil || req.ErrorCode != "" {
			return out, errInvalid
		}
		if req.Action == api.SubmissionStart {
			row = s.DB.QueryRowContext(ctx, startSubmissionSQL, caller, id)
		} else {
			row = s.DB.QueryRowContext(ctx, sendSubmissionSQL, caller, id, req.Attempt)
		}
	case api.SubmissionFinish:
		var code *string
		switch req.Status {
		case api.SubmissionAccepted:
			if req.RunID == nil || *req.RunID == uuid.Nil || req.ErrorCode != "" {
				return out, errInvalid
			}
		case api.SubmissionFailed, api.SubmissionUnknown:
			if req.RunID != nil || !submissionErrorCode.MatchString(req.ErrorCode) {
				return out, errInvalid
			}
			code = &req.ErrorCode
		default:
			return out, errInvalid
		}
		if req.Attempt <= 0 {
			return out, errInvalid
		}
		row = s.DB.QueryRowContext(ctx, finishSubmissionSQL, caller, id, req.Attempt, req.Status, req.RunID, code)
	default:
		return out, errInvalid
	}
	err := row.Scan(&out.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		err = errSubmissionAttempt
	}
	return out, err
}

const listSubmissionsSQL = `
WITH current_submissions AS NOT MATERIALIZED (
    SELECT submission_id, client_request_id, run_id, attempt_count, started_at,
           CASE WHEN status = 'submitting' AND deadline_at <= statement_timestamp()
                THEN CASE WHEN sent OR prior_uncertain THEN 'unknown' ELSE 'failed' END
                ELSE status END AS status,
           CASE WHEN status = 'submitting' AND deadline_at <= statement_timestamp()
                THEN CASE WHEN sent OR prior_uncertain THEN 'SYNC_OUTCOME_UNCONFIRMED' ELSE 'SCHEDULE_INTERRUPTED' END
                ELSE error_code END AS error_code,
           CASE WHEN status = 'submitting' AND deadline_at <= statement_timestamp()
                THEN greatest(deadline_at, updated_at) ELSE updated_at END AS updated_at
    FROM sync.schedule_submissions
    WHERE started_at >= coalesce($1::timestamptz, '-infinity'::timestamptz)
      AND started_at < $2
      AND (started_at, submission_id) < (coalesce($4::timestamptz, 'infinity'::timestamptz), $5::bigint)
)
SELECT submission_id, client_request_id, status, run_id, attempt_count, started_at, updated_at, error_code
FROM current_submissions
WHERE ($3 = '' OR status = $3)
ORDER BY started_at DESC, submission_id DESC
LIMIT $6`

type submissionCursor struct {
	Version      int                  `json:"v"`
	Resource     string               `json:"resource"`
	From         *time.Time           `json:"from"`
	To           time.Time            `json:"to"`
	Status       api.SubmissionStatus `json:"status"`
	StartedAt    time.Time            `json:"startedAt"`
	SubmissionID int64                `json:"submissionId"`
}

func validSubmissionStatus(status api.SubmissionStatus) bool {
	switch status {
	case "", api.SubmissionSubmitting, api.SubmissionAccepted, api.SubmissionFailed, api.SubmissionUnknown:
		return true
	default:
		return false
	}
}

func submissionQuery(q url.Values, now time.Time) (int, submissionCursor, error) {
	const resource = "schedule-submissions"
	c := submissionCursor{Version: 1, Resource: resource, Status: api.SubmissionStatus(q.Get("status"))}
	for key, values := range q {
		switch key {
		case "from", "to", "status", "limit", "marker":
			if len(values) == 1 {
				continue
			}
		}
		return 0, c, errInvalid
	}
	limit, err := reportLimit(q)
	if err != nil || !validSubmissionStatus(c.Status) {
		return 0, c, errInvalid
	}
	from, err := reportTime(q, "from")
	if err != nil {
		return 0, c, err
	}
	to, err := reportTime(q, "to")
	if err != nil {
		return 0, c, err
	}
	if raw := q.Get("marker"); raw != "" {
		if len(raw) > 4096 {
			return 0, c, errMarker
		}
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &c) != nil || c.Version != 1 || c.Resource != resource ||
			!validSubmissionStatus(c.Status) || !submissionWindow(c.From, c.To) ||
			c.SubmissionID <= 0 || c.StartedAt.IsZero() || !c.StartedAt.Before(c.To) ||
			c.From != nil && c.StartedAt.Before(*c.From) || c.StartedAt.Nanosecond()%1000 != 0 ||
			from != nil && (c.From == nil || !from.Equal(*c.From)) || to != nil && !to.Equal(c.To) ||
			q.Has("status") && api.SubmissionStatus(q.Get("status")) != c.Status {
			return 0, c, errMarker
		}
		c.To, c.StartedAt = c.To.UTC(), c.StartedAt.UTC()
		if c.From != nil {
			at := c.From.UTC()
			c.From = &at
		}
		return limit, c, nil
	}
	c.From, c.To = from, now.UTC().Truncate(time.Microsecond)
	if to != nil {
		c.To = *to
	}
	if !submissionWindow(c.From, c.To) {
		return 0, c, errInvalid
	}
	return limit, c, nil
}

func submissionWindow(from *time.Time, to time.Time) bool {
	return to.UTC().Year() >= 1 && to.UTC().Year() <= 9999 && (from == nil || validWindow(*from, to))
}

func (s Service) listSubmissions(ctx context.Context, q url.Values) (api.SubmissionsPage, error) {
	var out api.SubmissionsPage
	limit, cursor, err := submissionQuery(q, time.Now())
	if err != nil {
		return out, err
	}
	var from, position *time.Time
	if cursor.From != nil {
		at := ceilMicrosecond(*cursor.From)
		from = &at
	}
	if cursor.SubmissionID > 0 {
		position = &cursor.StartedAt
	}
	rows, err := s.DB.QueryContext(ctx, listSubmissionsSQL, from, ceilMicrosecond(cursor.To),
		cursor.Status, position, cursor.SubmissionID, limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.From, out.To, out.Limit = cursor.From, cursor.To, limit
	out.Items = []api.Submission{}
	for rows.Next() {
		var id int64
		var item api.Submission
		if err := rows.Scan(&id, &item.ClientRequestID, &item.Status, &item.RunID, &item.AttemptCount,
			&item.StartedAt, &item.UpdatedAt, &item.ErrorCode); err != nil {
			return out, err
		}
		if len(out.Items) == limit {
			data, err := json.Marshal(cursor)
			if err != nil {
				return out, err
			}
			out.NextMarker = base64.RawURLEncoding.EncodeToString(data)
			break
		}
		item.StartedAt, item.UpdatedAt = item.StartedAt.UTC(), item.UpdatedAt.UTC()
		cursor.StartedAt, cursor.SubmissionID = item.StartedAt, id
		out.Items = append(out.Items, item)
	}
	return out, rows.Err()
}
