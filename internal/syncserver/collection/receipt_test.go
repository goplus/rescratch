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
	for _, tc := range []struct {
		name    string
		receipt catalog.Receipt
		saved   settlement
		want    bool
	}{
		{name: "consistent receipt", receipt: base, saved: settled},
		{name: "no source published", receipt: catalog.Receipt{Status: model.CollectionResultInaccessible}, saved: settlement{}},
		{name: "version does not match", receipt: base, saved: settlement{Source: "bbbb"}, want: true},
		{name: "missing version", receipt: func() catalog.Receipt { r := base; r.VersionID = nil; return r }(), saved: settled, want: true},
		{name: "missing observation", receipt: func() catalog.Receipt { r := base; r.ObservationID = nil; return r }(), saved: settled, want: true},
		{name: "non-positive observation", receipt: func() catalog.Receipt { r := base; zero := int64(0); r.ObservationID = &zero; return r }(), saved: settled, want: true},
		{name: "missing commit", receipt: func() catalog.Receipt { r := base; r.CommitID = nil; return r }(), saved: settled, want: true},
		{name: "empty commit", receipt: func() catalog.Receipt { r := base; r.CommitID = ptr(""); return r }(), saved: settled, want: true},
		{name: "missing assets differ", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settled, want: true},
		{name: "missing assets match", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}},
		{name: "missing reason differs", receipt: func() catalog.Receipt {
			r := base
			r.MissingAssets = []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonBadHash}}
			return r
		}(), saved: settlement{Source: version, Missing: []model.MissingAsset{{MD5Ext: "cccc.svg", Reason: model.MissingAssetReasonMissing}}}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkReceipt(tc.receipt, tc.saved)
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
