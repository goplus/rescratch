package coreclient

import (
	"reflect"
	"testing"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	d "github.com/goplus/rescratch/internal/discovery"
)

func TestPayloadOutPreservesAllTaskPayloads(t *testing.T) {
	recovery := d.RecoveryRef("recovery-1")
	cursor := d.Cursor("cursor-1")
	commentID := d.CommentID(42)
	tests := []struct {
		name string
		in   d.Payload
		want any
	}{
		{"metadata range", d.MetadataPayload{CollectAvatar: true, Range: &d.IDRange{Low: 10, High: 20}, RecoveryRef: &recovery}, executorapi.MetadataPayload{CollectAvatar: true, Range: &executorapi.IDRange{Low: 10, High: 20}, RecoveryRef: ptrConvert(executorapi.RecoveryRef("recovery-1"))}},
		{"metadata ids", d.MetadataPayload{ProjectIDs: []d.ProjectID{1, 3, 5}}, executorapi.MetadataPayload{ProjectIDs: []executorapi.ProjectID{1, 3, 5}}},
		{"archive", d.ArchivePayload{ProjectID: 7, VersionKey: "version-1", RecoveryRef: &recovery}, executorapi.ArchivePayload{ProjectID: 7, VersionKey: "version-1", RecoveryRef: ptrConvert(executorapi.RecoveryRef("recovery-1"))}},
		{"comments", d.CommentsPayload{ProjectID: 8, Stream: d.RootComments, Cursor: &cursor, PageSize: 40, StopAtCommentID: &commentID, RecoveryRef: &recovery}, executorapi.CommentsPayload{ProjectID: 8, Stream: executorapi.RootComments, Cursor: ptrConvert(executorapi.Cursor("cursor-1")), PageSize: 40, StopAtCommentID: ptrConvert(executorapi.CommentID(42)), RecoveryRef: ptrConvert(executorapi.RecoveryRef("recovery-1"))}},
		{"repair", d.RepairPayload{ProjectID: 9, VersionKey: "version-2", AssetMD5Ext: "abc.png", RecoveryRef: &recovery}, executorapi.AssetCollectPayload{Kind: executorapi.AssetProject, Project: &executorapi.RepairPayload{ProjectID: 9, VersionKey: "version-2", AssetMD5Ext: "abc.png", RecoveryRef: ptrConvert(executorapi.RecoveryRef("recovery-1"))}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := payloadOut(tc.in)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("payloadOut() = %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
	if _, err := payloadOut(nil); err == nil {
		t.Fatal("unsupported payload must fail")
	}
}

func TestResultPageInPreservesNestedResultsAndNilValues(t *testing.T) {
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	observed := modified.Add(time.Minute)
	retry := modified.Add(time.Hour)
	views, loves, favorites := executorapi.Count(10), executorapi.Count(20), executorapi.Count(30)
	indexed, changed := true, false
	stored, verified := true, false
	obsRef := executorapi.ObservationRef("observation-1")
	receipt := executorapi.ReceiptRef("receipt-1")
	recovery := executorapi.RecoveryRef("recovery-1")
	errorCode := executorapi.ErrorCode("UPSTREAM")
	commentID := executorapi.CommentID(100)
	next := executorapi.Cursor("next")
	page := executorapi.ResultPage{
		Version:    2,
		TaskID:     "task-1",
		NextCursor: &next,
		Items: []executorapi.MetadataResult{{
			ModifiedAt: &modified, Snapshot: &executorapi.Observation{ObservationID: 11, ObservedAt: observed, Metrics: executorapi.Metrics{Views: &views, Loves: &loves, Favorites: &favorites}}, SharedAt: &modified,
			ProjectID: 7, ObservedAt: &observed, Outcome: executorapi.OutcomeSaved, ObservationRef: &obsRef, ReceiptRef: &receipt, RecoveryRef: &recovery,
			ErrorCode: &errorCode, IndexedNew: &indexed, Changed: &changed, RetryAt: &retry,
		}},
		Collection: &executorapi.CollectionResult{
			ProjectID: 8, Receipt: &receipt, Recovery: &recovery,
			Archive:  &executorapi.ArchiveResult{Version: executorapi.VersionID("version-1"), Complete: true, Missing: []executorapi.AssetMD5Ext{"a.png"}, Errors: map[executorapi.AssetMD5Ext]executorapi.RepairReason{"b.png": executorapi.RepairMissing}},
			Comments: &executorapi.CommentPage{SampledAt: modified, Read: 1, Added: 1, Duplicate: 0, Skipped: 0, Head: &commentID, Next: &next, Finished: true, Stop: "end"},
			Repair:   &executorapi.RepairResult{Asset: "c.png", Stored: &stored, Verified: &verified, Reason: executorapi.RepairBadHash, References: []executorapi.RepairReference{{ProjectID: 8, VersionID: "version-2", Resolved: true}}},
		},
	}
	got := resultPageIn(page)
	if got.Version != d.FactsVersion(2) || got.TaskID != "task-1" || got.NextCursor == nil || *got.NextCursor != "next" || len(got.Items) != 1 {
		t.Fatalf("page header was not converted: %#v", got)
	}
	item := got.Items[0]
	if item.Snapshot == nil || *item.Snapshot.Metrics.Views != 10 || *item.ObservationRef != "observation-1" || *item.ReceiptRef != "receipt-1" || *item.RecoveryRef != "recovery-1" || *item.ErrorCode != "UPSTREAM" || *item.IndexedNew != true || *item.Changed != false || !item.RetryAt.Equal(retry) {
		t.Fatalf("metadata result was not converted: %#v", item)
	}
	collection := got.Collection
	if collection == nil || collection.Archive == nil || collection.Archive.Errors["b.png"] != d.RepairMissing || collection.Comments == nil || collection.Comments.Head == nil || *collection.Comments.Head != 100 || collection.Repair == nil || len(collection.Repair.References) != 1 || !collection.Repair.References[0].Resolved {
		t.Fatalf("collection result was not converted: %#v", collection)
	}
	if resultPageIn(executorapi.ResultPage{}).Collection != nil || resultPageIn(executorapi.ResultPage{}).NextCursor != nil {
		t.Fatal("nil result page fields must remain nil")
	}
}

func TestAvatarResultConversion(t *testing.T) {
	item := executorapi.MetadataResult{
		ProjectID: 7, Outcome: executorapi.OutcomeSaved, ObservedAt: new(time.Now()),
		ObservationRef: new(executorapi.ObservationRef("obs")), ReceiptRef: new(executorapi.ReceiptRef("saved")), IndexedNew: new(true),
	}
	for _, tc := range []struct {
		avatar executorapi.AvatarPayload
		valid  bool
	}{
		{executorapi.AvatarPayload{ProjectID: 7, UserID: 22, Username: "creator"}, true},
		{executorapi.AvatarPayload{ProjectID: 8, UserID: 22, Username: "creator"}, false},
		{executorapi.AvatarPayload{ProjectID: 7, UserID: 0, Username: "creator"}, false},
		{executorapi.AvatarPayload{ProjectID: 7, UserID: 22, Username: " "}, false},
	} {
		a := tc.avatar
		item.Avatar = &a
		got := metadataResultIn(item)
		if got.Avatar == nil || *got.Avatar != (d.AvatarPayload{ProjectID: d.ProjectID(a.ProjectID), UserID: a.UserID, Username: a.Username}) {
			t.Fatalf("avatar changed during conversion: %+v -> %+v", a, got.Avatar)
		}
		apiErr := executorapi.ValidateResults([]executorapi.ProjectID{7}, []executorapi.MetadataResult{item})
		discoveryErr := d.ValidateResults([]d.ProjectID{7}, []d.MetadataResult{got})
		if (apiErr == nil) != tc.valid || (discoveryErr == nil) != tc.valid {
			t.Fatalf("avatar %+v: executor=%v discovery=%v", a, apiErr, discoveryErr)
		}
	}
	result := collectionResultIn(&executorapi.CollectionResult{ProjectID: 7, AvatarUserID: 22, Receipt: new(executorapi.ReceiptRef("avatar:22"))})
	if result.AvatarUserID != 22 || result.Receipt == nil || *result.Receipt != "avatar:22" {
		t.Fatal(result)
	}
}

func ptrConvert[T any](v T) *T { return &v }

func TestBatchConversion(t *testing.T) {
	for _, p := range []d.Payload{d.ArchivePayload{ProjectID: 1}, d.RepairPayload{ProjectID: 2}, d.AvatarPayload{ProjectID: 3}, d.CommentsPayload{ProjectID: 4}, d.MetadataPayload{}, nil} {
		raw, err := payloadOut(d.BatchPayload{Members: []d.TaskSpec{{WorkKey: "member", Payload: p}}})
		if _, meta := p.(d.MetadataPayload); p == nil || meta {
			if err == nil {
				t.Fatal(p)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		item := raw.(executorapi.BatchPayload).Batch[0]
		if item.Key != "member" {
			t.Fatal(item)
		}
		switch p.(type) {
		case d.ArchivePayload:
			if item.Archive.ProjectID != 1 {
				t.Fatal(item)
			}
		case d.RepairPayload:
			if item.Asset.Project.ProjectID != 2 {
				t.Fatal(item)
			}
		case d.AvatarPayload:
			if item.Asset.Avatar.ProjectID != 3 {
				t.Fatal(item)
			}
		case d.CommentsPayload:
			if item.Comments.ProjectID != 4 {
				t.Fatal(item)
			}
		}
	}
	u := &executorapi.ItemUsage{Requests: 5, Download: 6, Upload: 7, WorkerMS: 8, DurationMS: 9}
	page := resultPageIn(executorapi.ResultPage{Results: []executorapi.ItemResult{{Key: "member", ProjectID: 4, Usage: u, ErrorCode: "missing"}, {Key: "next"}}})
	v := page.Results[0]
	if v.Key != "member" || v.ProjectID != 4 || v.ErrorCode != "missing" || v.Measured.Duration != 9 || *v.Measured.Usage.WorkerMS != 8 || *v.Measured.Usage.UploadBytes != 7 || *v.Measured.Usage.DownloadBytes != 6 || *v.Measured.Usage.HTTPRequests != 5 || page.Results[1].Measured != nil {
		t.Fatal(page)
	}
}
