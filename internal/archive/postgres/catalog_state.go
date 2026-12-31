package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/goplus/rescratch/internal/archive"
)

const RepoPrefix = archive.ProjectRepoPrefix

func RepoID(id int64) string { return archive.ProjectRepoID(id) }

// ProjectRepoID applies the same unpublished-project fallback and binding check as ProjectState.
func (s *Service) ProjectRepoID(ctx context.Context, id int64) (string, error) {
	expected := RepoID(id)
	var repo string
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2) FROM mirror.projects WHERE project_id=$1`, id, expected).Scan(&repo)
	if errors.Is(err, sql.ErrNoRows) {
		return expected, nil
	}
	if err != nil {
		return "", err
	}
	if repo != expected {
		return "", ErrInvalidArgument
	}
	return repo, nil
}

func (s *Service) ProjectState(ctx context.Context, id int64) (archive.State, error) {
	state := archive.State{ProjectID: id, RepoID: RepoID(id)}
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2), status, last_observed_at FROM mirror.projects WHERE project_id=$1`,
		id, state.RepoID).Scan(&state.RepoID, &state.Status, &state.LastObservedAt)
	switch {
	case err == nil:
		state.Exists = true
	case !errors.Is(err, sql.ErrNoRows):
		return archive.State{}, err
	}
	if state.RepoID != RepoID(id) {
		return archive.State{}, ErrInvalidArgument
	}
	return state, nil
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func publicationReceipt(ctx context.Context, q rowQueryer, publisher, key string) (int64, string, archive.PublicationReceipt, error) {
	record, found, err := lookupPublication(ctx, q, archive.PublicationKey{Publisher: publisher, ID: key})
	if err == nil && !found {
		err = sql.ErrNoRows
	}
	var receipt archive.PublicationReceipt
	if err == nil {
		err = json.Unmarshal(record.Receipt, &receipt)
	}
	return record.ProjectID, record.Digest, receipt, err
}
