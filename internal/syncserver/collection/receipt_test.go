package collection

import (
	"encoding/json"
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
	withSource := receiptRequestFields{Source: &struct{}{}, Metadata: &struct{}{}}
	metadataOnly := receiptRequestFields{Metadata: &struct{}{}}
	ptr := func(v string) *string { return &v }
	errorObservation := catalog.Receipt{ProjectID: 1, PublicationID: "key", RepoID: "scratch-1",
		Status: model.CollectionResultFailed, ObservationID: &observation}
	localMissing := []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
	for _, tc := range []struct {
		name    string
		receipt catalog.Receipt
		saved   settlement
		request receiptRequestFields
		want    bool
	}{
		{name: "consistent receipt", receipt: base, saved: settled, request: withSource},
		{name: "version does not match", receipt: base, saved: settlement{Source: "bbbb"}, request: withSource, want: true},
		{name: "missing version", receipt: func() catalog.Receipt { r := base; r.VersionID = nil; return r }(), saved: settled, request: withSource, want: true},
		{name: "missing observation", receipt: func() catalog.Receipt { r := base; r.ObservationID = nil; return r }(), saved: settled, request: withSource, want: true},
		{name: "non-positive observation", receipt: func() catalog.Receipt { r := base; zero := int64(0); r.ObservationID = &zero; return r }(), saved: settled, request: withSource, want: true},
		{name: "missing commit", receipt: func() catalog.Receipt { r := base; r.CommitID = nil; return r }(), saved: settled, request: withSource, want: true},
		{name: "empty commit", receipt: func() catalog.Receipt { r := base; r.CommitID = ptr(""); return r }(), saved: settled, request: withSource, want: true},
		{name: "missing assets differ", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settled, request: withSource, want: true},
		{name: "missing assets match", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}, request: withSource},
		{name: "missing reason differs", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonBadHash}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}, request: withSource, want: true},
		{name: "error observation without source", receipt: errorObservation, saved: settlement{Source: version, KeepSource: true}, request: metadataOnly},
		{name: "error observation after a confirmed missing asset", receipt: errorObservation,
			saved: settlement{Source: version, KeepSource: true, Missing: localMissing}, request: metadataOnly},
		{name: "error observation naming a version", receipt: func() catalog.Receipt {
			r := errorObservation
			r.VersionID = &version
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, request: metadataOnly, want: true},
		{name: "error observation naming a commit", receipt: func() catalog.Receipt {
			r := errorObservation
			r.CommitID = &commit
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, request: metadataOnly, want: true},
		{name: "error observation without observation", receipt: func() catalog.Receipt {
			r := errorObservation
			r.ObservationID = nil
			return r
		}(), saved: settlement{Source: version, KeepSource: true}, request: metadataOnly, want: true},
		{name: "inaccessible without observation", receipt: catalog.Receipt{ProjectID: 1, PublicationID: "key", RepoID: "scratch-1",
			Status: model.CollectionResultInaccessible}, saved: settlement{}},
		{name: "unknown project without metadata or observation", receipt: catalog.Receipt{Status: model.CollectionResultFailed},
			saved: settlement{ErrorCode: "PUBLIC_STATUS_UNCONFIRMED"}},
		{name: "known project without metadata has an observation", receipt: errorObservation},
		{name: "non-positive optional observation", receipt: catalog.Receipt{Status: model.CollectionResultFailed,
			ObservationID: new(int64(0))}, want: true},
		{name: "error observation names unpublished missing assets", receipt: func() catalog.Receipt {
			r := errorObservation
			r.MissingAssets = localMissing
			return r
		}(), saved: settlement{Source: version, KeepSource: true, Missing: localMissing}, request: metadataOnly, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkReceipt(tc.receipt, tc.saved, tc.request)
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

func TestReceiptRequestFields(t *testing.T) {
	for _, tc := range []struct {
		name             string
		body             string
		source, metadata bool
	}{
		{name: "source and metadata present", body: `{"metadata":{"id":1},"source":{"path":"project.json","sha256":"aa","size":1}}`, source: true, metadata: true},
		{name: "metadata only", body: `{"metadata":{"id":1},"source":null}`, metadata: true},
		{name: "both omitted", body: `{"result":"error","collectionStatus":"failed"}`},
		{name: "both null", body: `{"metadata":null,"source":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request receiptRequestFields
			if err := json.Unmarshal([]byte(tc.body), &request); err != nil {
				t.Fatal(err)
			}
			if (request.Source != nil) != tc.source || (request.Metadata != nil) != tc.metadata {
				t.Fatalf("source present=%v metadata present=%v", request.Source != nil, request.Metadata != nil)
			}
		})
	}
}
