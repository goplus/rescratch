package discovery

import (
	"context"
	"errors"
	"testing"
	"time"
)

type receiptProbe struct {
	Repository
	entered chan TaskID
	release chan struct{}
}

func (p *receiptProbe) SubmissionForTask(ctx context.Context, id TaskID) (*Submission, error) {
	return &Submission{}, nil
}
func (p *receiptProbe) ApplyCollection(ctx context.Context, event InboxEvent, _ *CollectionResult, _ time.Time) error {
	p.entered <- event.TaskID
	if event.TaskID == "first" {
		select {
		case <-p.release:
			return errors.New("temporary failure")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestApplyPageOrdersTargetAcrossTasks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	p := &receiptProbe{entered: make(chan TaskID, 3), release: make(chan struct{})}
	e := Engine{Store: p}
	a, b := TargetID(1), TargetID(2)
	events := []InboxEvent{{TaskID: "first", TargetID: &a}, {TaskID: "later", TargetID: &a}, {TaskID: "other", TargetID: &b}}
	failed := map[receiptGroup]bool{}
	result := make(chan bool, 1)
	go func() {
		progress, err := e.applyPage(ctx, events, time.Now(), failed)
		result <- progress && err != nil
	}()
	seen := map[TaskID]bool{}
	for range 2 {
		select {
		case id := <-p.entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("different targets did not run concurrently")
		}
	}
	close(p.release)
	if !<-result || !seen["first"] || !seen["other"] || len(p.entered) != 0 || !failed[receiptGroup{target: a}] {
		t.Fatal(seen, failed)
	}
	if progress, err := e.applyPage(ctx, events[1:2], time.Now(), failed); err != nil || progress || len(p.entered) != 0 {
		t.Fatal(progress, err)
	}
}
