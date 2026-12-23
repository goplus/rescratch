package discovery

import (
	"fmt"
	"testing"
	"time"
)

func TestCollectionEstimates(t *testing.T) {
	cold := CollectionDefaults{
		Archive:         .8,
		SaveRate:        .95,
		InitialMean:     10,
		IncrementalMean: 2,
		Repair:          map[RepairReason]float64{RepairTimeout: .7},
	}
	archive := CollectionInputs{
		Total:     10000,
		Saved:     9000,
		Confirmed: 100,
		Success:   70,
	}
	if got := archive.Expected(GroupArchive, cold); got != 800 {
		t.Fatal(got)
	}
	repair := CollectionInputs{
		Reason:    RepairTimeout,
		Round:     2,
		Total:     1000,
		Saved:     800,
		Confirmed: 100,
		Success:   60,
	}
	if got := repair.Expected(GroupRepair, cold); got != 700 {
		t.Fatal(got)
	}
	repair.Success = 0
	repair.Saved = 0
	if got := repair.Expected(GroupRepair, cold); got != 0 {
		t.Fatal(got)
	}
	initial := CollectionInputs{
		Confirmed: 100,
		Success:   95,
		Added:     2375,
	}
	if got := initial.Expected(GroupComments, cold); got != 23750 {
		t.Fatal(got)
	}
	increment := CollectionInputs{
		Incremental: true,
		Growth:      60,
		Days:        2,
		Elapsed:     2,
		Previous:    40,
	}
	if got := increment.Expected(GroupComments, cold); got != 19000 {
		t.Fatal(got)
	}
	for added, hours := range map[Count]int{0: 168, 40: 96, 80: 48, 4000: 1} {
		if got := CommentInterval(added, 8); got != time.Duration(hours)*time.Hour {
			t.Fatal(got)
		}
	}
	if CommentInterval(0, 0) != 24*time.Hour {
		t.Fatal("missing history")
	}
}

func TestCollectionUsage(t *testing.T) {
	now := time.Now().UTC()
	in := CollectionInputs{}
	for j := 1; j <= 20; j++ {
		in.Samples = append(in.Samples, UsageSample{
			TaskID:     TaskID(fmt.Sprint(j)),
			Mode:       ExecutionFetch,
			Objects:    1,
			OccurredAt: now.Add(-time.Hour),
			AppliedAt:  now,
			DurationMS: new(Milliseconds(j)),
			Succeeded:  true,
			Usage: Usage{
				DownloadBytes: new(ByteCount(j)),
				UploadBytes:   new(ByteCount(j)),
				WorkerMS:      new(Milliseconds(j)),
			},
		})
	}
	defaults := UsageDefault{
		TaskType:    TaskArchive,
		BaseObjects: 1,
		Version:     "test",
		Usage: Usage{
			HTTPRequests:  new(RequestCount(3)),
			DownloadBytes: new(ByteCount(4096)),
			UploadBytes:   new(ByteCount(50)),
			WorkerMS:      new(Milliseconds(500)),
		},
	}
	if err := in.Resources(GroupArchive, now, defaults); err != nil {
		t.Fatal(err)
	}
	if *in.Duration.MedianMS != 11 || *in.Usage.Values.DownloadBytes != 11 || *in.Usage.Values.HTTPRequests != 3 {
		t.Fatal(in)
	}
	in.Samples[19].Usage.DownloadBytes = new(ByteCount(200))
	for _, g := range []Group{GroupArchive, GroupRepair, GroupComments} {
		defaults.TaskType, _ = g.TaskType()
		want := ByteCount(20)
		if g == GroupComments {
			want = 11
		}
		if err := in.Resources(g, now, defaults); err != nil || *in.Usage.Values.DownloadBytes != want {
			t.Fatalf("%s download=%v err=%v", g, in.Usage.Values, err)
		}
	}
	defaults.TaskType = TaskArchive
	in.Samples = in.Samples[:19]
	if err := in.Resources(GroupArchive, now, defaults); err != nil {
		t.Fatal(err)
	}
	if in.Duration.MedianMS != nil || *in.Usage.Values.DownloadBytes != 4096 {
		t.Fatal(in)
	}
}
func TestRootCommentBoundary(t *testing.T) {
	at := time.Now().UTC()
	c := CommentsCheckpoint{
		Stream: RootComments,
		PageNo: 1,
	}
	page := CommentPage{
		SampledAt: at,
		Read:      40,
		Added:     40,
		Head:      new(CommentID(100)),
		Next:      new(Cursor("second")),
		Stop:      "more",
	}
	var err error
	for _, next := range []Cursor{"second", "third"} {
		page.Next = &next
		c, err = c.Advance(page)
		if err != nil || c.CoveredAt != nil || c.Finished {
			t.Fatal(c, err)
		}
		page.SampledAt = page.SampledAt.Add(time.Minute)
		page.Head = nil
	}
	if c.PageNo != 3 || c.AddedSoFar != 80 {
		t.Fatal(c)
	}
	page.Next = nil
	page.Stop = "boundary"
	page.Finished = true
	if _, err = c.Advance(page); err == nil {
		t.Fatal("initial boundary accepted")
	}
	page.Stop = "end"
	c, err = c.Advance(page)
	if err != nil || !c.CoveredAt.Equal(at) || *c.StopAtCommentID != 100 || c.AddedSoFar != 0 {
		t.Fatal(c, err)
	}
	page.Stop = "boundary"
	page.Head = new(CommentID(110))
	page.Added = 0
	page.Duplicate = 40
	c, err = c.Advance(page)
	if err != nil || *c.StopAtCommentID != 110 || !c.CoveredAt.Equal(page.SampledAt) {
		t.Fatal(c, err)
	}
}
