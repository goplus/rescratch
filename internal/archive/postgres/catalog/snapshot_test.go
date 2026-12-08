package catalog

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
)

// Only the snapshot operations should be reached by the publication decision.
type snapshotRepository struct {
	Repository
	commits map[string][]archiveapi.RepositoryFile
	writes  []storage.SnapshotRequest
}

func (r *snapshotRepository) FilesInTx(_ context.Context, _ *sql.Tx, _, commit string) ([]archiveapi.RepositoryFile, error) {
	files, ok := r.commits[commit]
	if !ok {
		return nil, storage.ErrCommitNotFound
	}
	return files, nil
}

func (r *snapshotRepository) ApplyInTx(_ context.Context, _ *sql.Tx, _ string, d archive.Decision, trees archive.Trees) (archive.Commit, error) {
	var parent *string
	if trees.Current != nil {
		parent = &trees.Current.CommitID
	}
	id, err := archive.ApplyDecision(d, func(mode archive.CommitMode, t archive.Tree) (string, error) {
		r.writes = append(r.writes, storage.SnapshotRequest{Mode: mode, ParentCommitID: parent, Files: t.Files})
		return "new", nil
	})
	return archive.Commit{CommitID: id}, err
}

func TestPublicationSnapshotWithRepositoryStub(t *testing.T) {
	source := archiveapi.RepositoryFile{Path: "project.json", SHA256: strings.Repeat("a", 64), Size: 1}
	asset := archiveapi.RepositoryFile{Path: strings.Repeat("c", 32) + ".png", SHA256: strings.Repeat("b", 64), Size: 2}
	full := []archiveapi.RepositoryFile{asset, source}
	partial := []archiveapi.RepositoryFile{source}
	current := "partial"
	p := archiveapi.Publication{RepoID: RepoID(54), Source: &archiveapi.Source{RepositoryFile: source}}
	cases := []struct {
		name           string
		head, previous string
		snapshot       archiveapi.Snapshot
		hasAsset, late bool
		id             string
		mode           archivebase.CommitMode
		improves       bool
	}{
		{"complete missing asset", current, current, archiveapi.Snapshot{Kind: "replace", ExpectedHead: &current, Files: full}, true, false, "new", archivebase.CommitModeMain, true},
		{"reuse unchanged head", "full", "full", archiveapi.Snapshot{Kind: "reuse", CommitID: "full"}, true, false, "full", "", true},
		{"poorer snapshot does not move head", "full", "full", archiveapi.Snapshot{Kind: "replace", ExpectedHead: new("full"), Files: partial}, false, false, "new", archivebase.CommitModeDetached, false},
		{"late observation reuses old commit", "full", "full", archiveapi.Snapshot{Kind: "reuse", CommitID: "partial"}, false, true, "partial", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &snapshotRepository{commits: map[string][]archiveapi.RepositoryFile{"partial": partial, "full": full}}
			req := p
			req.Snapshot = &tc.snapshot
			if tc.hasAsset {
				req.Assets = []archiveapi.Asset{{MD5Ext: asset.Path, Status: "ok", Object: &archiveapi.Object{SHA256: asset.SHA256, Size: asset.Size}}}
			}
			id, improves, err := New(nil, repo).publishSnapshot(t.Context(), req, &tc.previous, &tc.head, tc.late)
			if err != nil || id != tc.id || improves != tc.improves {
				t.Fatalf("decision = (%q, %t, %v)", id, improves, err)
			}
			if tc.mode == "" {
				if len(repo.writes) != 0 {
					t.Fatalf("unexpected snapshot: %+v", repo.writes)
				}
				return
			}
			if len(repo.writes) != 1 {
				t.Fatalf("writes = %d", len(repo.writes))
			}
			w := repo.writes[0]
			if w.Mode != tc.mode || !sameString(w.ParentCommitID, &tc.head) || !slices.Equal(w.Files, tc.snapshot.Files) {
				t.Fatalf("snapshot = %+v", w)
			}
		})
	}
	t.Run("return to previously complete version", func(t *testing.T) {
		repo := &snapshotRepository{commits: map[string][]archiveapi.RepositoryFile{"other": {{Path: "project.json", SHA256: strings.Repeat("d", 64), Size: 1}}, "full": full, "partial": partial}}
		req := p
		req.Snapshot = &archiveapi.Snapshot{Kind: "reuse", CommitID: "partial"}
		observation, improves, err := New(nil, repo).publishSnapshot(t.Context(), req, new("full"), new("other"), false)
		if err != nil || observation != "partial" || improves || len(repo.writes) != 1 {
			t.Fatalf("revert: %s %v %+v %v", observation, improves, repo.writes, err)
		}
		w := repo.writes[0]
		if w.Mode != archivebase.CommitModeMain || !sameString(w.ParentCommitID, new("other")) || !slices.Equal(w.Files, full) {
			t.Fatalf("main: %+v", w)
		}
	})
	t.Run("stale head", func(t *testing.T) {
		repo := &snapshotRepository{}
		p.Snapshot = &archiveapi.Snapshot{Kind: "replace", ExpectedHead: new("old"), Files: partial}
		_, _, err := New(nil, repo).publishSnapshot(t.Context(), p, nil, &current, false)
		var conflict *storage.RefConflict
		if !errors.As(err, &conflict) || !sameString(conflict.CurrentHead, &current) || len(repo.writes) != 0 {
			t.Fatalf("stale request: %v, writes = %d", err, len(repo.writes))
		}
	})
}

func sameString(a, b *string) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}
