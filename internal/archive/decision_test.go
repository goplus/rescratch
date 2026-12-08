package archive

import (
	"errors"
	"reflect"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

func TestDecide(t *testing.T) {
	a, b, c := File{Path: "a"}, File{Path: "b"}, File{Path: "c"}
	previous := &Tree{CommitID: "previous", Files: []File{a, b}}
	for _, tc := range []struct {
		name        string
		kind        archiveapi.SnapshotKind
		late        bool
		files, head []File
		revert      bool
		mode        CommitMode
		id          string
	}{
		{"improved", "replace", false, []File{a, b}, []File{a}, false, Main, ""},
		{"unchanged", "replace", false, []File{a, b}, []File{a, b}, false, "", "head"},
		{"revert then detach", "replace", false, []File{a}, []File{c}, true, Detached, ""},
		{"revert then return former head", "replace", false, []File{a}, []File{a}, true, "", "head"},
		{"late different", "replace", true, []File{a}, []File{c}, false, Detached, ""},
		{"late identical", "replace", true, []File{a}, []File{a}, false, "", "head"},
		{"reuse creates main", "reuse", false, []File{a, b}, []File{c}, false, Main, ""},
		{"revert then return named commit", "reuse", false, []File{a}, []File{c}, true, "", "named"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := &Tree{CommitID: "head", Files: tc.head}
			trees := Trees{Tree{tc.kind, "named", &head.CommitID, tc.files}, previous, head}
			got, err := Decide(tc.late, trees)
			want := Decision{CommitID: tc.id, Mode: tc.mode}
			if tc.revert {
				want.RevertMain = previous
			}
			if tc.mode != "" {
				want.NewCommit = &trees.Snapshot
			}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("decision %+v, want %+v, error %v", got, want, err)
			}
			var writes []CommitMode
			id, err := ApplyDecision(got, func(mode CommitMode, tree Tree) (string, error) {
				writes = append(writes, mode)
				if tc.revert && len(writes) == 1 {
					if mode != Main || !reflect.DeepEqual(tree, *previous) {
						t.Fatal("wrong revert", mode, tree)
					}
					return "reverted", nil
				}
				if mode != tc.mode || !reflect.DeepEqual(tree, trees.Snapshot) {
					t.Fatal("wrong snapshot", mode, tree)
				}
				return "new", nil
			})
			wantID, n := tc.id, 0
			if tc.revert {
				n++
			}
			if tc.mode != "" {
				n++
				wantID = "new"
			}
			if err != nil || id != wantID || len(writes) != n {
				t.Fatalf("id=%s writes=%v err=%v", id, writes, err)
			}

		})
	}
}

func TestFirstAndStaleHead(t *testing.T) {
	trees := Trees{Snapshot: Tree{Kind: "replace"}}
	d, err := Decide(false, trees)
	if err != nil || d.Mode != Main || d.NewCommit == nil {
		t.Fatal(d, err)
	}
	trees.Current = &Tree{CommitID: "actual"}
	_, err = Decide(false, trees)
	var conflict *RefConflict
	if !errors.Is(err, ErrStaleHead) || !errors.As(err, &conflict) || *conflict.CurrentHead != "actual" {
		t.Fatal(err)
	}
}
