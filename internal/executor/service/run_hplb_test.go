package service

import (
	"testing"

	"github.com/goplus/rescratch/internal/executor/hplb"
)

func TestHPLBConcurrencyUsesConfiguredStages(t *testing.T) {
	got, classes := hplbConcurrency(Collection{
		Workers:            2,
		MetadataWorkers:    3,
		AssetWorkers:       4,
		AssetCheckWorkers:  5,
		AssetUploadWorkers: 6,
	})
	if got != 22 {
		t.Fatalf("max in-flight = %d, want 22", got)
	}
	if classes[hplb.ClassScratch].MaxInFlight != 14 || classes[hplb.ClassArchive].MaxInFlight != 8 {
		t.Fatalf("class limits = %+v", classes)
	}
}

func TestHPLBConcurrencyUsesAssetDefaults(t *testing.T) {
	got, classes := hplbConcurrency(Collection{Workers: 1, MetadataWorkers: 1, AssetWorkers: 2})
	if got != 9 {
		t.Fatalf("max in-flight = %d, want 9", got)
	}
	if classes[hplb.ClassScratch].MaxInFlight != 6 || classes[hplb.ClassArchive].MaxInFlight != 3 {
		t.Fatalf("class limits = %+v", classes)
	}
}
