package handler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

func TestBatchValidationAndRouting(t *testing.T) {
	a := d.BatchItem{Key: "archive", Archive: &d.ArchivePayload{ProjectID: 42, VersionKey: "obs:x"}}
	c := d.BatchItem{Key: "page", Comments: &d.CommentsPayload{ProjectID: 42, PageSize: 40, Stream: d.RootComments}}
	u := d.BatchItem{Key: "user", Asset: &d.AssetCollectPayload{Kind: d.AssetAvatar, Avatar: &d.AvatarPayload{ProjectID: 42, UserID: 1, Username: "one"}}}
	asset := func(key, name string) d.BatchItem {
		return d.BatchItem{Key: key, Asset: &d.AssetCollectPayload{Kind: d.AssetProject, Project: &d.RepairPayload{ProjectID: 42, VersionKey: d.VersionKey(strings.Repeat("a", 64)), AssetMD5Ext: d.AssetMD5Ext(strings.Repeat(name, 32) + ".svg")}}}
	}
	x, y := asset("x", "a"), asset("y", "b")
	for _, items := range [][]d.BatchItem{{x, y}, {a}, {c}, {u}} {
		if err := (batchPayload{Batch: items}).Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for i, items := range [][]d.BatchItem{nil, {{Key: " "}}, {{Key: "k"}}, {x, x}, {x, asset("y", "a")}, {x, u}, {u, x}, {u, {Key: "u2", Asset: u.Asset}}, {a, c}, {c, {Key: "next", Comments: c.Comments}}, {a, {Key: "j", Archive: a.Archive}}, {{Key: "j", Archive: a.Archive, Asset: u.Asset}}, {{Key: "k", Archive: &d.ArchivePayload{}}}, {{Key: "k", Comments: &d.CommentsPayload{}}}, {{Key: "k", Asset: &d.AssetCollectPayload{}}}} {
		if (batchPayload{Batch: items}).Validate() == nil {
			t.Errorf("accepted invalid input %d", i)
		}
	}
	for _, tc := range []struct {
		first d.BatchItem
		limit int
	}{{a, 512}, {c, 2000}, {x, 256}} {
		batch := make([]d.BatchItem, tc.limit+1)
		batch[0] = tc.first
		if (batchPayload{Batch: batch}).Validate() == nil {
			t.Error(tc.limit)
		}
	}
	calls := 0
	registry := Registry(Operations{
		Archive: func(context.Context, ProjectArchivePayload, executor.Progress) (executor.Result, error) {
			t.Fatal("single item handler")
			return executor.Result{}, nil
		},
		Batch: func(_ context.Context, kind api.TaskType, items []d.BatchItem, _ executor.Progress) (executor.Result, error) {
			calls++
			if kind != api.ProjectArchive || len(items) != 1 || items[0].Key != "archive" {
				t.Fatal(kind, items)
			}
			return executor.Result{}, nil
		},
	})
	for _, tc := range []struct {
		items []d.BatchItem
		want  error
	}{{[]d.BatchItem{a}, ErrMissingResultRef}, {[]d.BatchItem{x}, ErrInvalidPayload}, {nil, ErrInvalidPayload}} {
		raw, err := json.Marshal(d.BatchPayload{Batch: tc.items})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = registry[api.ProjectArchive].Execute(t.Context(), api.Dispatch{Payload: raw}, executor.Progress{}); !errors.Is(err, tc.want) {
			t.Fatal(err, tc.want)
		}
	}
	if calls != 1 {
		t.Fatal(calls)
	}
}
