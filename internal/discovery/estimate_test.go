package discovery_test

import (
	"errors"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestScanEstimateColdStartAndConfirmedResults(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	input := d.ScanInput{
		Objects:   1000,
		AsOf:      now,
		ColdStart: .2,
		Mode:      d.ExecutionFetch,
	}
	defaults := d.UsageDefault{
		Version:     "fixture.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			DownloadBytes: ptr(d.ByteCount(4096)),
			UploadBytes:   ptr(d.ByteCount(3277)),
			WorkerMS:      ptr(d.Milliseconds(240)),
		},
	}
	got, err := d.EstimateScan(input, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if got.Value != 200 || *got.Usage.HTTPRequests != 1000 || *got.Usage.UploadBytes != 3277000 || got.DurationMS != nil {
		t.Fatalf("cold start: %+v", got)
	}
	input.Accessible = 200
	input.Inaccessible = 780
	got, err = d.EstimateScan(input, defaults)
	if err != nil || got.Value != 204 {
		t.Fatalf("confirmed results: %+v, %v", got, err)
	}
	input.Accessible = 0
	got, err = d.EstimateScan(input, defaults)
	if err != nil || got.Value != 0 {
		t.Fatalf("real zero: %+v, %v", got, err)
	}
	defaults.Usage.UploadBytes = nil
	_, err = d.EstimateScan(input, defaults)
	var missing *d.MissingUsageError
	if !errors.As(err, &missing) || missing.Resource != "upload_bytes" {
		t.Fatalf("missing usage: %v", err)
	}
}

func TestScanEstimateWindowDimensionAndSampleThreshold(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	input := d.ScanInput{
		Objects:     50,
		AsOf:        now,
		ColdStart:   .2,
		Mode:        d.ExecutionFetch,
		Concurrency: 2,
	}
	defaults := d.UsageDefault{
		Version:     "fixture.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			DownloadBytes: ptr(d.ByteCount(99)),
			UploadBytes:   ptr(d.ByteCount(99)),
			WorkerMS:      ptr(d.Milliseconds(99)),
		},
	}
	for i := range 20 {
		input.Samples = append(input.Samples, d.UsageSample{
			TaskID:      d.TaskID(string(rune('a' + i))),
			Objects:     50,
			Mode:        d.ExecutionFetch,
			OccurredAt:  now.Add(-time.Hour),
			AppliedAt:   now.Add(-time.Minute),
			Concurrency: 2,
			Succeeded:   true,
			DurationMS:  ptr(d.Milliseconds(1000)),
			Usage: d.Usage{
				DownloadBytes: ptr(d.ByteCount(100)),
				UploadBytes:   ptr(d.ByteCount(i * 50)),
				WorkerMS:      ptr(d.Milliseconds(0)),
			},
		})
	}
	got, err := d.EstimateScan(input, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if *got.Usage.DownloadBytes != 100 || *got.Usage.UploadBytes != 475 || *got.Usage.WorkerMS != 0 || got.DurationMS == nil || *got.DurationMS != 1000 {
		t.Fatalf("history: %+v", got)
	}
	input.Samples[19].Usage.DownloadBytes = nil
	input.Samples[19].OccurredAt = now
	got, err = d.EstimateScan(input, defaults)
	if err != nil || *got.Usage.DownloadBytes != 4950 || got.DurationMS != nil {
		t.Fatalf("19 samples: %+v, %v", got, err)
	}
	input.Samples[19].OccurredAt = now.Add(-30 * 24 * time.Hour)
	got, err = d.EstimateScan(input, defaults)
	if err != nil || *got.Usage.DownloadBytes != 4950 || *got.Usage.UploadBytes != 475 || got.DurationMS == nil {
		t.Fatalf("independent dimensions / inclusive start: %+v, %v", got, err)
	}
	input.Samples = append(input.Samples, input.Samples[0])
	got, err = d.EstimateScan(input, defaults)
	if err != nil || *got.Usage.DownloadBytes != 4950 {
		t.Fatalf("duplicate sample: %+v, %v", got, err)
	}
}

func TestRefreshUsageBandsAndDuration(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	input := d.ScanInput{
		Follow: &d.FollowHistory{
			Group: d.GroupRefresh,
			Band:  1,
		},
		Objects:   1,
		Mode:      d.ExecutionFetch,
		AsOf:      now,
		ColdStart: .2,
	}
	defaults := d.UsageDefault{
		Version:     "fixture",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			DownloadBytes: ptr(d.ByteCount(42)),
			WorkerMS:      ptr(d.Milliseconds(23)),
		},
	}
	for i := range 20 {
		input.Samples = append(input.Samples, d.UsageSample{
			TaskID:     d.TaskID(string(rune('a' + i))),
			Objects:    1,
			Mode:       d.ExecutionFetch,
			OccurredAt: now.Add(-30 * 24 * time.Hour),
			AppliedAt:  now,
			DurationMS: ptr(d.Milliseconds(i + 1)),
			Succeeded:  true,
			Band:       ptr(1),
			Usage: d.Usage{
				DownloadBytes: ptr(d.ByteCount(15)),
				UploadBytes:   ptr(d.ByteCount(5)),
				WorkerMS:      ptr(d.Milliseconds(9)),
			},
		})
	}
	input.Samples[0].Band = ptr(2)
	input.Samples[0].Succeeded = false
	got, err := d.EstimateScan(input, defaults)
	if err != nil || got.DurationMS != nil || *got.Usage.WorkerMS != 23 || *got.Usage.DownloadBytes != 42 || *got.Usage.UploadBytes != 5 {
		t.Fatal(got, err)
	}
	basis := got.Snapshot.Inputs.(d.ScanEstimateInputs).Duration
	if basis.Samples != 19 || basis.Omitted != "insufficient_samples" || basis.MedianMS != nil {
		t.Fatal(basis)
	}
	input.Samples[0].Band = ptr(1)
	input.Samples[0].Succeeded = true
	got, err = d.EstimateScan(input, d.UsageDefault{})
	if err != nil || got.DurationMS == nil || *got.DurationMS != 11 || *got.Usage.WorkerMS != 9 || *got.Usage.DownloadBytes != 15 {
		t.Fatal(got, err)
	}
}
