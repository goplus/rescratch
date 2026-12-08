package archive

import (
	"errors"
	"slices"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
)

type CommitID = string
type CommitMode = archivebase.CommitMode

const (
	Main     = archivebase.CommitModeMain
	Detached = archivebase.CommitModeDetached
)

type File = archiveapi.RepositoryFile

type Tree struct {
	Kind         archivebase.SnapshotKind
	CommitID     CommitID
	ExpectedHead *CommitID
	Files        []File
}

type Trees struct {
	Snapshot Tree
	Previous *Tree
	Current  *Tree
}

type Decision struct {
	RevertMain *Tree
	CommitID   CommitID
	NewCommit  *Tree
	Mode       CommitMode
}

var ErrStaleHead = errors.New("main ref does not match expected head")

type RefConflict struct{ CurrentHead *CommitID }

func (e *RefConflict) Error() string { return ErrStaleHead.Error() }
func (e *RefConflict) Unwrap() error { return ErrStaleHead }

// CheckHead also lets the adapter reject a stale replace before reading any trees.
func CheckHead(kind archivebase.SnapshotKind, expected, current *CommitID) error {
	if kind == archivebase.SnapshotKindReuse {
		return nil
	}
	if (expected == nil) != (current == nil) {
		return &RefConflict{current}
	}
	if expected != nil && *expected != *current {
		return &RefConflict{current}
	}
	return nil
}

func (t Trees) improves() bool {
	if t.Previous == nil {
		return true
	}
	present := make(map[File]struct{}, len(t.Snapshot.Files))
	for _, f := range t.Snapshot.Files {
		present[f] = struct{}{}
	}
	for _, f := range t.Previous.Files {
		if _, ok := present[f]; !ok {
			return false
		}
	}
	return true
}

func Decide(late bool, t Trees) (Decision, error) {
	d, _, err := t.Decision(late)
	return d, err
}

// Decision also reports whether to update the stored version and its asset list.
func (t Trees) Decision(late bool) (Decision, bool, error) {
	var current *CommitID
	if t.Current != nil {
		current = &t.Current.CommitID
	}
	if err := CheckHead(t.Snapshot.Kind, t.Snapshot.ExpectedHead, current); err != nil {
		return Decision{}, false, err
	}
	improves := t.improves()
	sameHead := t.Current != nil && slices.Equal(t.Snapshot.Files, t.Current.Files)
	var d Decision
	if t.Current != nil && t.Previous != nil && !late && !improves && !slices.Equal(t.Current.Files, t.Previous.Files) {
		d.RevertMain = t.Previous
	}
	switch {
	case t.Snapshot.Kind == archivebase.SnapshotKindReuse && (late || !improves || sameHead):
		d.CommitID = t.Snapshot.CommitID
	case sameHead:
		d.CommitID = t.Current.CommitID
	default:
		d.NewCommit = &t.Snapshot
		d.Mode = Main
		if late || !improves {
			d.Mode = Detached
		}
	}
	return d, improves, nil
}
