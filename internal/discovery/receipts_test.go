package discovery

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type receiptProbe struct {
	Repository
	entered chan TaskID
	release chan struct{}
}

func (p *receiptProbe) MarkApplyFailure(context.Context, EventID, error, time.Time) error { return nil }
func (p *receiptProbe) SubmissionForTask(ctx context.Context, id TaskID) (*Submission, error) {
	return &Submission{}, nil
}
func (p *receiptProbe) ApplyCollection(ctx context.Context, event InboxEvent, _ *CollectionResult, _ time.Time) error {
	p.entered <- event.TaskID
	if event.TaskID == "archive" {
		<-p.release
	}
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

func TestSharedRepairWaitsForEarlierArchive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &receiptProbe{entered: make(chan TaskID, 3), release: make(chan struct{})}
		e := Engine{Store: p}
		events := []InboxEvent{
			{TaskID: "archive", Group: GroupArchive},
			{TaskID: "repair", Group: GroupRepair},
			{TaskID: "next", Group: GroupArchive},
		}
		done := make(chan error, 1)
		go func() {
			_, err := e.applyPage(t.Context(), events, time.Now(), map[receiptGroup]bool{})
			done <- err
		}()
		synctest.Wait()
		if len(p.entered) != 1 || <-p.entered != "archive" {
			t.Fatal("repair overtook pending archive")
		}
		close(p.release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(p.entered) != 2 || <-p.entered != "repair" || <-p.entered != "next" {
			t.Fatal("unexpected receipt order")
		}
	})
}

func TestPartialProgressBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		calls := 0
		runLoop(ctx, "test", func(context.Context, time.Time) (bool, error) {
			calls++
			if calls == 2 {
				cancel()
			}
			return true, errors.New("transient")
		})
		if time.Since(start) < time.Second {
			t.Fatal("immediate retry despite error")
		}
	})
}

type healthyFeed struct{ SchedulerClient }

func (healthyFeed) WatchEvents(_ context.Context, cur EventCursor) (EventPage, error) {
	next := Cursor("nonterminal")
	return EventPage{NextCursor: &next}, nil
}

type healthyStore struct {
	Repository
	cursor EventCursor
}

func (s *healthyStore) Cursor(context.Context, SubscriptionID) (EventCursor, error) {
	return s.cursor, nil
}
func (s *healthyStore) Receive(_ context.Context, _ EventCursor, p EventPage, _ time.Time) error {
	s.cursor.NextCursor = p.NextCursor
	return nil
}

func TestNonTerminalPageAdvancesWithoutReconcile(t *testing.T) {
	e := Engine{Store: &healthyStore{}, Core: healthyFeed{}}
	for _, want := range []bool{true, false} {
		progress, fatal, err := e.receive(t.Context(), time.Now(), false)
		if progress != want || fatal || err != nil {
			t.Fatal(progress, fatal, err)
		}
		// 健康订阅没有缺口，不应访问未实现的 MissingReceipts。
		if _, err := e.repairGap(t.Context(), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
}

type queuedArchives struct {
	Repository
	started chan Group
	release chan struct{}
}

func (q *queuedArchives) ApplyCollection(ctx context.Context, ev InboxEvent, _ *CollectionResult, _ time.Time) error {
	q.started <- ev.Group
	if ev.Group == GroupArchive {
		<-q.release
	}
	return nil
}

func TestReceiptGroupsShareApplySlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queuedArchives{started: make(chan Group, 9), release: make(chan struct{})}
		e := Engine{Store: q}
		var events []InboxEvent
		for _, id := range []TaskID{"1", "2", "3", "4", "5", "6", "7", "8"} {
			events = append(events, InboxEvent{TaskID: id, Group: GroupArchive})
		}
		events = append(events, InboxEvent{TaskID: "9", Group: GroupComments})
		done := make(chan error, 1)
		go func() {
			_, err := e.applyPage(t.Context(), events, time.Now(), map[receiptGroup]bool{})
			done <- err
		}()
		synctest.Wait()
		n := len(q.started)
		close(q.release)
		if n != 5 {
			t.Fatalf("wanted one comment and four blocked archive receipts, got %d", n)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
