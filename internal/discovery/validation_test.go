package discovery_test

import (
	"math"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestDurationBucketsAndUsageOverflow(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	defaults := d.UsageDefault{
		Version:     "test.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			DownloadBytes: ptr(d.ByteCount(1)),
			UploadBytes:   ptr(d.ByteCount(1)),
			WorkerMS:      ptr(d.Milliseconds(1)),
		},
	}
	for _, tc := range []struct {
		objects, sample d.Count
		match           bool
	}{
		{
			10,
			1,
			true,
		},
		{
			11,
			10,
			false,
		},
		{
			100,
			11,
			true,
		},
		{
			101,
			100,
			false,
		},
		{
			1000,
			101,
			true,
		},
		{
			1001,
			1000,
			false,
		},
		{
			1001,
			2000,
			true,
		},
	} {
		in := d.ScanInput{
			Objects:     tc.objects,
			AsOf:        now,
			Mode:        d.ExecutionFetch,
			Concurrency: 2,
			ColdStart:   .2,
		}
		for i := range 20 {
			in.Samples = append(in.Samples, d.UsageSample{
				TaskID:      d.TaskID(string(rune('a' + i))),
				Objects:     tc.sample,
				Mode:        d.ExecutionFetch,
				Concurrency: 2,
				OccurredAt:  now.Add(-time.Minute),
				AppliedAt:   now.Add(-time.Second),
				Succeeded:   true,
				DurationMS:  ptr(d.Milliseconds(100 + i)),
			})
		}
		out, err := d.EstimateScan(in, defaults)
		if err != nil {
			t.Fatal(err)
		}
		if (out.DurationMS != nil) != tc.match {
			t.Fatalf("bucket %d vs %d duration=%v", tc.objects, tc.sample, out.DurationMS)
		}
		if out.DurationMS != nil && *out.DurationMS != 110 {
			t.Fatal("median ceiling", *out.DurationMS)
		}
	}
	defaults.Usage.UploadBytes = ptr(d.ByteCount(math.MaxInt64))
	if _, err := d.EstimateScan(d.ScanInput{
		Objects: 2,
		AsOf:    now,
		Mode:    d.ExecutionFetch,
	}, defaults); err == nil {
		t.Fatal("overflow accepted")
	}
}

func TestResultValidationRejectsUnverifiedAndDuplicateItems(t *testing.T) {
	now := time.Now().UTC()
	good := d.MetadataResult{
		ProjectID:      1,
		Outcome:        d.OutcomeSaved,
		ObservedAt:     &now,
		ObservationRef: ptr(d.ObservationRef("obs")),
		ReceiptRef:     ptr(d.ReceiptRef("receipt")),
		IndexedNew:     ptr(false),
	}
	if err := d.ValidateResults([]d.ProjectID{1}, []d.MetadataResult{good}); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*d.MetadataResult){
		func(i *d.MetadataResult) { i.ReceiptRef = nil }, func(i *d.MetadataResult) { i.ObservedAt = nil }, func(i *d.MetadataResult) { i.IndexedNew = nil }, func(i *d.MetadataResult) { i.ProjectID = 2 }, func(i *d.MetadataResult) { i.Outcome = d.OutcomeRejected },
	} {
		item := good
		change(&item)
		if err := d.ValidateResults([]d.ProjectID{1}, []d.MetadataResult{item}); err == nil {
			t.Fatal("invalid result accepted")
		}
	}
	if err := d.ValidateResults([]d.ProjectID{1, 2}, []d.MetadataResult{good, good}); err == nil {
		t.Fatal("duplicate item accepted")
	}
}
