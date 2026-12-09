package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	api "github.com/goplus/rescratch/api/sync"
)

const defaultIDs = "config/m1-project-ids.txt"

func main() {
	url := flag.String("sync-url", "http://127.0.0.1:8091", "Sync service URL")
	file := flag.String("ids", defaultIDs, "one project ID per line")
	checksum := flag.String("sha256-file", "", "expected SHA-256 file; the bundled list is checked by default")
	requestID := flag.String("request-id", "", "stable request ID for this submission and its retries")
	startID := flag.String("start-id", "", "inclusive first project ID for range mode")
	endID := flag.String("end-id", "", "inclusive last project ID for range mode")
	flag.Parse()
	if *startID != "" || *endID != "" {
		if *startID == "" || *endID == "" {
			fmt.Fprintln(os.Stderr, "start-id and end-id must be provided together")
			os.Exit(1)
		}
		if *file != defaultIDs || *checksum != "" || *requestID != "" {
			fmt.Fprintln(os.Stderr, "range mode cannot be combined with ids, sha256-file, or request-id")
			os.Exit(1)
		}
		start, end, err := parseRange(*startID, *endID)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		token := os.Getenv("RESCRATCH_SCHEDULE_TOKEN")
		if err := runRange(ctx, &http.Client{Timeout: 30 * time.Second}, *url, token, start, end, rangePollPeriod, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := schedule(*url, *file, *checksum, *requestID); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func schedule(url, file, checksum, requestID string) (scheduleErr error) {
	if requestID == "" {
		return errors.New("-request-id is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Timeout: 30 * time.Second}
	token := os.Getenv("RESCRATCH_SCHEDULE_TOKEN")
	attempt, err := api.RecordSubmission(ctx, client, url, token, api.SubmissionUpdate{
		Action: api.SubmissionStart, ClientRequestID: requestID,
	})
	if err != nil {
		return fmt.Errorf("register Schedule submission: %w", err)
	}
	outcome := api.SubmissionUpdate{
		Action: api.SubmissionFinish, ClientRequestID: requestID, Attempt: attempt,
		Status: api.SubmissionFailed, ErrorCode: "SCHEDULE_INTERRUPTED",
	}
	finishAttempted := false
	finish := func() error {
		finishAttempted = true
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := api.RecordSubmission(writeCtx, client, url, token, outcome); err != nil {
			return fmt.Errorf("record Schedule submission outcome: %w", err)
		}
		return nil
	}
	defer func() {
		if !finishAttempted {
			if err := finish(); err != nil {
				scheduleErr = errors.Join(scheduleErr, err)
			}
		}
	}()

	raw, err := os.ReadFile(file)
	if err != nil {
		outcome.ErrorCode = "PROJECT_LIST_READ_FAILED"
		return err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if checksum == "" && file == defaultIDs {
		checksum = "config/m1-project-ids.sha256"
	}
	if checksum != "" {
		sum, err := os.ReadFile(checksum)
		if err != nil {
			outcome.ErrorCode = "CHECKSUM_READ_FAILED"
			return err
		}
		fields := strings.Fields(string(sum))
		if len(fields) == 0 || fields[0] != digest {
			outcome.ErrorCode = "CHECKSUM_MISMATCH"
			return errors.New("project list SHA-256 mismatch")
		}
	}
	ids, err := parseIDs(raw)
	if err != nil {
		outcome.ErrorCode = "INVALID_PROJECT_LIST"
		return err
	}
	if file == defaultIDs && len(ids) != 1000 {
		outcome.ErrorCode = "INVALID_PROJECT_LIST"
		return errors.New("the bundled project list must contain 1000 IDs")
	}
	if _, err = api.RecordSubmission(ctx, client, url, token, api.SubmissionUpdate{
		Action: api.SubmissionSend, ClientRequestID: requestID, Attempt: attempt,
	}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !errors.Is(err, context.Canceled) {
			outcome.ErrorCode = "SUBMISSION_PREPARE_FAILED"
		}
		return fmt.Errorf("prepare Schedule submission: %w", err)
	}
	run, err := api.Submit(ctx, client, url, token, api.SubmitRequest{
		ClientRequestID: requestID, Source: "fixed-list", ProjectIDs: ids, ConfigSHA256: digest,
	})
	if err != nil {
		outcome.Status, outcome.ErrorCode = api.SubmissionUnknown, "SYNC_OUTCOME_UNCONFIRMED"
		var rejection *api.HTTPError
		if errors.As(err, &rejection) {
			switch rejection.Code {
			case "INVALID_ARGUMENT", "UNAUTHENTICATED", "PERMISSION_DENIED", "REQUEST_MISMATCH", "RUN_ACTIVE", "UNSUPPORTED_MEDIA_TYPE":
				if rejection.Status >= 400 && rejection.Status < 500 {
					outcome.Status, outcome.ErrorCode = api.SubmissionFailed, rejection.Code
				}
			}
		}
		return err
	}
	outcome.Status, outcome.RunID, outcome.ErrorCode = api.SubmissionAccepted, &run.RunID, ""
	if err := finish(); err != nil {
		return fmt.Errorf("Sync accepted run %s: %w", run.RunID, err)
	}
	return json.NewEncoder(os.Stdout).Encode(run)
}

func parseIDs(data []byte) ([]int64, error) {
	var ids []int64
	seen := make(map[int64]bool)
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		id, err := strconv.ParseInt(sc.Text(), 10, 64)
		if err != nil || id < 1 || seen[id] {
			return nil, fmt.Errorf("invalid or duplicate project ID at line %d", len(ids)+1)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, errors.New("empty project list")
	}
	return ids, nil
}
