package collection

import (
	"errors"
	"testing"

	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/model"
)

func TestCheckReceiptRequiresThisPublication(t *testing.T) {
	version := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	commit := "commit-1"
	observation := int64(7)
	base := catalog.Receipt{ProjectID: 1, PublicationID: "key", RepoID: "scratch-1", Status: model.CollectionResultComplete,
		VersionID: &version, CommitID: &commit, ObservationID: &observation}
	settled := settlement{Source: version}
	ptr := func(v string) *string { return &v }
	errorObservation := catalog.Receipt{ProjectID: 1, PublicationID: "key", RepoID: "scratch-1",
		Status: model.CollectionResultFailed, ObservationID: &observation}
	for _, tc := range []struct {
		name      string
		receipt   catalog.Receipt
		saved     settlement
		hasSource bool
		want      bool
	}{
		{name: "consistent receipt", receipt: base, saved: settled, hasSource: true},
		{name: "version does not match", receipt: base, saved: settlement{Source: "bbbb"}, hasSource: true, want: true},
		{name: "missing version", receipt: func() catalog.Receipt { r := base; r.VersionID = nil; return r }(), saved: settled, hasSource: true, want: true},
		{name: "missing observation", receipt: func() catalog.Receipt { r := base; r.ObservationID = nil; return r }(), saved: settled, hasSource: true, want: true},
		{name: "non-positive observation", receipt: func() catalog.Receipt { r := base; zero := int64(0); r.ObservationID = &zero; return r }(), saved: settled, hasSource: true, want: true},
		{name: "missing commit", receipt: func() catalog.Receipt { r := base; r.CommitID = nil; return r }(), saved: settled, hasSource: true, want: true},
		{name: "empty commit", receipt: func() catalog.Receipt { r := base; r.CommitID = ptr(""); return r }(), saved: settled, hasSource: true, want: true},
		{name: "missing assets differ", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settled, hasSource: true, want: true},
		{name: "missing assets match", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}, hasSource: true},
		{name: "missing reason differs", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonBadHash}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}, hasSource: true, want: true},
		{name: "error observation without source", receipt: errorObservation, saved: settlement{Source: version, KeepSource: true}, hasSource: false},
		{name: "error observation naming a version", receipt: func() catalog.Receipt {
			r := errorObservation
			r.VersionID = &version
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, hasSource: false, want: true},
		{name: "error observation naming a commit", receipt: func() catalog.Receipt {
			r := errorObservation
			r.CommitID = &commit
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, hasSource: false, want: true},
		{name: "error observation without observation", receipt: func() catalog.Receipt {
			r := errorObservation
			r.ObservationID = nil
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, hasSource: false, want: true},
		{name: "inaccessible without observation", receipt: catalog.Receipt{ProjectID: 1, PublicationID: "key", RepoID: "scratch-1",
			Status: model.CollectionResultInaccessible}, saved: settlement{}, hasSource: false},
		{name: "error observation missing assets differ", receipt: func() catalog.Receipt {
			r := errorObservation
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, hasSource: false, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkReceipt(tc.receipt, tc.saved, tc.hasSource)
			if !tc.want {
				if err != nil {
					t.Fatalf("unexpected rejection: %v", err)
				}
				return
			}
			if !errors.Is(err, archiveerr.Conflict) || archiveerr.Code(err) != "PUBLICATION_RECEIPT_MISMATCH" {
				t.Fatalf("want receipt mismatch conflict, got %v", err)
			}
		})
	}
}

func TestPublicationHasSource(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want bool
	}{
		{name: "source present", body: `{"repoId":"scratch-1","source":{"path":"project.json","sha256":"aa","size":1},"result":"ok"}`, want: true},
		{name: "source omitted", body: `{"repoId":"scratch-1","result":"error","collectionStatus":"failed"}`, want: false},
		{name: "source null", body: `{"repoId":"scratch-1","source":null}`, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := publicationHasSource([]byte(tc.body))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("publicationHasSource = %v, want %v", got, tc.want)
			}
		})
	}
}
