package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
)

const (
	rangeBatchSize     int64 = 1000
	rangePollPeriod          = 2 * time.Second
	rangePollMaxPeriod       = 30 * time.Second
	rangePollMaxErrors       = 5
)

// rangeBatch 是一个闭区间批次，ID 数量不超过 Sync 的默认上限。
type rangeBatch struct {
	Number  int
	StartID int64
	EndID   int64
	IDs     []int64
}

func parseRange(start, end string) (int64, int64, error) {
	startID, err := strconv.ParseInt(start, 10, 64)
	if err != nil || startID <= 0 || strconv.FormatInt(startID, 10) != start {
		return 0, 0, errors.New("start-id must be a positive int64")
	}
	endID, err := strconv.ParseInt(end, 10, 64)
	if err != nil || endID <= 0 || strconv.FormatInt(endID, 10) != end {
		return 0, 0, errors.New("end-id must be a positive int64")
	}
	if endID < startID {
		return 0, 0, errors.New("end-id must be greater than or equal to start-id")
	}
	return startID, endID, nil
}

func rangeBatchCount(startID, endID int64) int64 {
	return (endID-startID)/rangeBatchSize + 1
}

func nextRangeBatch(startID, endID int64, number int) rangeBatch {
	remaining := endID - startID + 1
	size := rangeBatchSize
	if remaining < size {
		size = remaining
	}
	last := startID + size - 1
	ids := make([]int64, 0, size)
	for id := startID; ; id++ {
		ids = append(ids, id)
		if id == last {
			break
		}
	}
	return rangeBatch{Number: number, StartID: startID, EndID: last, IDs: ids}
}

func nextBatchStart(batch rangeBatch, endID int64) (int64, bool) {
	if batch.EndID == endID {
		return 0, false
	}
	return batch.EndID + 1, true
}

// runRange 顺序提交并等待一个闭区间的全部 Sync 批次。
func runRange(ctx context.Context, client *http.Client, baseURL, token string, startID, endID int64, pollPeriod time.Duration, output io.Writer) error {
	if startID <= 0 || endID < startID || pollPeriod < 0 {
		return errors.New("invalid range scheduler settings")
	}
	logger := log.New(output, "", log.LstdFlags|log.LUTC)
	total := rangeBatchCount(startID, endID)
	executionID := uuid.NewString()
	logger.Printf("scheduler started execution=%s range=[%d,%d] batches=%d", executionID, startID, endID, total)
	completed := int64(0)
	current := startID
	for number := int64(1); ; number++ {
		batch := nextRangeBatch(current, endID, int(number))
		requestID := fmt.Sprintf("range-%s-batch-%06d", executionID, batch.Number)
		run, err := submitRangeBatch(ctx, client, baseURL, token, requestID, startID, endID, batch, logger)
		if err != nil {
			logger.Printf("scheduler stopped completed=%d failed=%d pending=%d", completed, 1, total-completed-1)
			return err
		}
		if err := waitForRun(ctx, client, baseURL, token, run.RunID, pollPeriod, logger, batch); err != nil {
			logger.Printf("scheduler stopped completed=%d failed=%d pending=%d", completed, 1, total-completed-1)
			return err
		}
		completed++
		if next, ok := nextBatchStart(batch, endID); ok {
			current = next
			continue
		}
		logger.Printf("scheduler completed range=[%d,%d] batches=%d completed=%d failed=0", startID, endID, total, completed)
		return nil
	}
}

func submitRangeBatch(ctx context.Context, client *http.Client, baseURL, token, requestID string, rangeStart, rangeEnd int64, batch rangeBatch, logger *log.Logger) (run api.Run, retErr error) {
	attempt, err := api.RecordSubmission(ctx, client, baseURL, token, api.SubmissionUpdate{
		Action: api.SubmissionStart, ClientRequestID: requestID,
	})
	if err != nil {
		return api.Run{}, fmt.Errorf("register batch %d: %w", batch.Number, err)
	}
	finishAttempted := false
	finish := func(update api.SubmissionUpdate) error {
		finishAttempted = true
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := api.RecordSubmission(writeCtx, client, baseURL, token, update)
		return err
	}
	defer func() {
		if !finishAttempted {
			if err := finish(api.SubmissionUpdate{ClientRequestID: requestID, Action: api.SubmissionFinish, Attempt: attempt, Status: api.SubmissionFailed, ErrorCode: "SCHEDULE_INTERRUPTED"}); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("record interrupted batch %d: %w", batch.Number, err))
			}
		}
	}()
	if _, err = api.RecordSubmission(ctx, client, baseURL, token, api.SubmissionUpdate{
		ClientRequestID: requestID, Action: api.SubmissionSend, Attempt: attempt,
	}); err != nil {
		if ctx.Err() != nil {
			return api.Run{}, ctx.Err()
		}
		finishErr := finish(api.SubmissionUpdate{ClientRequestID: requestID, Action: api.SubmissionFinish, Attempt: attempt, Status: api.SubmissionFailed, ErrorCode: "SUBMISSION_PREPARE_FAILED"})
		return api.Run{}, errors.Join(fmt.Errorf("prepare batch %d: %w", batch.Number, err), finishErr)
	}
	run, err = api.Submit(ctx, client, baseURL, token, api.SubmitRequest{
		ClientRequestID: requestID,
		Source:          fmt.Sprintf("range:%d-%d", rangeStart, rangeEnd),
		ProjectIDs:      batch.IDs,
	})
	if err != nil {
		status, code := submissionFailure(err)
		finishErr := finish(api.SubmissionUpdate{ClientRequestID: requestID, Action: api.SubmissionFinish, Attempt: attempt, Status: status, ErrorCode: code})
		return api.Run{}, errors.Join(fmt.Errorf("submit batch %d: %w", batch.Number, err), finishErr)
	}
	if err := finish(api.SubmissionUpdate{ClientRequestID: requestID, Action: api.SubmissionFinish, Attempt: attempt, Status: api.SubmissionAccepted, RunID: &run.RunID}); err != nil {
		return api.Run{}, fmt.Errorf("record accepted batch %d: %w", batch.Number, err)
	}
	logger.Printf("batch %d/%d submitted start=%d end=%d count=%d run=%s", batch.Number, rangeBatchCount(rangeStart, rangeEnd), batch.StartID, batch.EndID, len(batch.IDs), run.RunID)
	return run, nil
}

func submissionFailure(err error) (api.SubmissionStatus, string) {
	var httpErr *api.HTTPError
	if errors.As(err, &httpErr) && httpErr.Status >= 400 && httpErr.Status < 500 {
		switch httpErr.Code {
		case "INVALID_ARGUMENT", "UNAUTHENTICATED", "PERMISSION_DENIED", "REQUEST_MISMATCH", "RUN_ACTIVE", "UNSUPPORTED_MEDIA_TYPE":
			return api.SubmissionFailed, httpErr.Code
		}
	}
	return api.SubmissionUnknown, "SYNC_OUTCOME_UNCONFIRMED"
}

func waitForRun(ctx context.Context, client *http.Client, baseURL, token string, runID uuid.UUID, pollPeriod time.Duration, logger *log.Logger, batch rangeBatch) error {
	delay := pollPeriod
	queryErrors := 0
	for {
		run, err := api.GetRun(ctx, client, baseURL, token, runID)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			queryErrors++
			if !retryableRunQuery(err) || queryErrors > rangePollMaxErrors {
				return fmt.Errorf("query batch %d run %s: %w", batch.Number, runID, err)
			}
			logger.Printf("batch %d query retry=%d run=%s error=%v", batch.Number, queryErrors, runID, err)
			if err := waitPoll(ctx, delay); err != nil {
				return err
			}
			delay = nextPollPeriod(delay)
			continue
		}
		queryErrors = 0
		switch run.Status {
		case "running":
			logger.Printf("batch %d waiting run=%s pending=%d collecting=%d pauses=%d throttles=%d", batch.Number, runID, run.PendingCount, run.CollectingCount, run.PauseCount, run.ThrottleCount)
			if err := waitPoll(ctx, delay); err != nil {
				return err
			}
			delay = nextPollPeriod(delay)
		case "succeeded":
			logger.Printf("batch %d completed status=%s run=%s complete=%d partial=%d inaccessible=%d failed=%d", batch.Number, run.Status, runID, run.CompleteCount, run.PartialCount, run.InaccessibleCount, run.FailedCount)
			if run.FailedCount > 0 {
				return fmt.Errorf("batch %d run %s completed with %d failed projects", batch.Number, runID, run.FailedCount)
			}
			return nil
		case "failed", "cancelled":
			return fmt.Errorf("batch %d run %s ended with status %s", batch.Number, runID, run.Status)
		default:
			return fmt.Errorf("batch %d run %s returned unknown status %q", batch.Number, runID, run.Status)
		}
	}
}

func retryableRunQuery(err error) bool {
	var httpErr *api.HTTPError
	if !errors.As(err, &httpErr) {
		return true
	}
	return httpErr.Status == http.StatusRequestTimeout || httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500
}

func nextPollPeriod(current time.Duration) time.Duration {
	if current <= 0 {
		return 0
	}
	if current >= rangePollMaxPeriod/2 {
		return rangePollMaxPeriod
	}
	return current * 2
}

func waitPoll(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
