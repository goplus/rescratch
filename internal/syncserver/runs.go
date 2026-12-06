package syncserver

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
	"github.com/lib/pq"
)

var (
	errInvalid  = errors.New("invalid task request")
	errActive   = errors.New("a run is already active")
	errMismatch = errors.New("request ID already used for a different project list")
)

type Service struct {
	DB          *sql.DB
	MaxProjects int
	Workers     int
	RPS         float64
}

func (s Service) submit(ctx context.Context, caller string, req api.SubmitRequest) (api.Run, bool, error) {
	var run api.Run
	validLabel := func(value string) bool {
		return value != "" && len(value) <= 128 && strings.TrimSpace(value) == value && strings.IndexFunc(value, unicode.IsControl) < 0
	}
	if !validLabel(req.ClientRequestID) || !validLabel(req.Source) || len(req.ProjectIDs) == 0 || len(req.ProjectIDs) > s.MaxProjects {
		return run, false, errInvalid
	}
	if req.ConfigSHA256 != "" {
		decoded, err := hex.DecodeString(req.ConfigSHA256)
		if err != nil || len(decoded) != sha256.Size || hex.EncodeToString(decoded) != req.ConfigSHA256 {
			return run, false, errInvalid
		}
	}
	ids := slices.Clone(req.ProjectIDs)
	slices.Sort(ids)
	for i, id := range ids {
		if id <= 0 || i > 0 && ids[i-1] == id {
			return run, false, errInvalid
		}
	}
	canonical, _ := json.Marshal(ids)
	digest := fmt.Sprintf("%x", sha256.Sum256(canonical))
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return run, false, err
	}
	defer tx.Rollback()
	// Serialize submitters with each other; workers can still settle existing tasks.
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(55303,1)"); err != nil {
		return run, false, err
	}
	var saved string
	err = tx.QueryRowContext(ctx, `SELECT run_id,status,configured_project_count,request_sha256
 FROM sync.collection_runs WHERE requested_by=$1 AND client_request_id=$2`, caller, req.ClientRequestID).Scan(&run.RunID, &run.Status, &run.ProjectCount, &saved)
	if err == nil {
		if saved != digest {
			return run, false, errMismatch
		}
		run.ResultsPath = api.RunsPath + "/" + run.RunID.String() + "/results"
		return run, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return run, false, err
	}
	run.RunID = uuid.New()
	run.Status = "running"
	run.ProjectCount = len(ids)
	run.ResultsPath = api.RunsPath + "/" + run.RunID.String() + "/results"
	_, err = tx.ExecContext(ctx, `INSERT INTO sync.collection_runs
 (run_id,requested_by,client_request_id,request_sha256,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
 VALUES ($1,$2,$3,$4,$5,nullif($6,''),$7,'running',now(),$8,$9)`, run.RunID, caller, req.ClientRequestID, digest, req.Source, req.ConfigSHA256, len(ids), s.RPS, s.Workers)
	var conflict *pq.Error
	if errors.As(err, &conflict) && conflict.Code == "23505" && conflict.Constraint == "collection_runs_one_running_idx" {
		return run, false, errActive
	}
	if err != nil {
		return run, false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO sync.collection_run_results(run_id,project_id,status)
 SELECT $1,project_id,'pending' FROM unnest($2::bigint[]) AS ids(project_id)`, run.RunID, pq.Array(ids))
	if err != nil {
		return run, false, err
	}
	return run, true, tx.Commit()
}
