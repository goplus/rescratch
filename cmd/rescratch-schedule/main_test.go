package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
)

func TestFixedFileSubmissionAndDigest(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "ids.txt")
	checksum := filepath.Join(dir, "ids.sha256")
	ids := []byte("382035329\r\n618149742\r\n")
	rawSum := fmt.Sprintf("%x", sha256.Sum256(ids))
	if err := os.WriteFile(file, ids, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(checksum, []byte(rawSum+"  ids.txt\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", "test-schedule-file-token")
	var calls int
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if acknowledgeSubmission(t, w, r) {
			return
		}
		if r.Method != "POST" || r.URL.Path != api.RunsPath || r.Header.Get("Authorization") != "Bearer test-schedule-file-token" {
			t.Error("unexpected endpoint or credentials")
		}
		var req api.SubmitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.ClientRequestID != "stable" || req.ConfigSHA256 != rawSum || req.Source != "fixed-list" || !reflect.DeepEqual(req.ProjectIDs, []int64{382035329, 618149742}) {
			t.Errorf("wrong submission: %+v", req)
		}
		calls++
		w.WriteHeader(202)
		_ = json.NewEncoder(w).Encode(api.Run{RunID: uuid.New(), Status: "running", ProjectCount: 2})
	}))
	defer endpoint.Close()
	if err := schedule(endpoint.URL, file, checksum, "stable"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("11\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := schedule(endpoint.URL, file, checksum, "stable"); err == nil || calls != 1 {
		t.Fatal(calls, err)
	}
	for _, bad := range []string{"", "1\n1\n", "0\n", "1.5", "1\n\n2"} {
		if _, err := parseIDs([]byte(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestCommandSubmitsBundledList(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", "test-schedule-file-token")
	id := uuid.New()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if acknowledgeSubmission(t, w, r) {
			return
		}
		var req api.SubmitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.ProjectIDs) != 1000 || req.ClientRequestID != "fixed-run" || len(req.ConfigSHA256) != 64 {
			t.Errorf("unexpected fixed list: count=%d request=%q error=%v", len(req.ProjectIDs), req.ClientRequestID, err)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "running", ProjectCount: 1000, ResultsPath: api.RunsPath + "/" + id.String() + "/results"})
	}))
	defer s.Close()
	output, err := os.CreateTemp(t.TempDir(), "schedule-output")
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	savedFlags, savedArgs, savedOutput := flag.CommandLine, os.Args, os.Stdout
	defer func() { flag.CommandLine, os.Args, os.Stdout = savedFlags, savedArgs, savedOutput }()
	flag.CommandLine = flag.NewFlagSet("rescratch-schedule", flag.ContinueOnError)
	os.Args = []string{"rescratch-schedule", "-sync-url", s.URL, "-request-id", "fixed-run"}
	os.Stdout = output
	main()
	if _, err = output.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	var result api.Run
	if err = json.NewDecoder(output).Decode(&result); err != nil || result.RunID != id || result.ProjectCount != 1000 {
		t.Fatalf("scheduler output: %+v, %v", result, err)
	}
}

func TestCommandSchedulesRange(t *testing.T) {
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", "test-schedule-range-token")
	runID := uuid.New()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == api.ScheduleSubmissionsPath:
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
		case r.URL.Path == api.RunsPath && r.Method == http.MethodPost:
			var req api.SubmitRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !reflect.DeepEqual(req.ProjectIDs, []int64{100, 101}) {
				t.Errorf("range request = %+v, %v", req, err)
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(api.Run{RunID: runID, Status: "running", ProjectCount: 2})
		case r.URL.Path == api.RunPath(runID) && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: runID.String(), Status: "succeeded", ConfiguredProjectCount: 2, CompleteCount: 2})
		default:
			http.NotFound(w, r)
		}
	}))
	defer s.Close()
	output, err := os.CreateTemp(t.TempDir(), "range-output")
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	savedFlags, savedArgs, savedOutput := flag.CommandLine, os.Args, os.Stdout
	defer func() { flag.CommandLine, os.Args, os.Stdout = savedFlags, savedArgs, savedOutput }()
	flag.CommandLine = flag.NewFlagSet("rescratch-schedule", flag.ContinueOnError)
	os.Args = []string{"rescratch-schedule", "-sync-url", s.URL, "-start-id", "100", "-end-id", "101"}
	os.Stdout = output
	main()
	if _, err = output.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(output)
	if err != nil || !bytes.Contains(raw, []byte("scheduler completed")) {
		t.Fatalf("range output = %q, %v", raw, err)
	}
}

func TestCommandWarnsInsecureHTTP(t *testing.T) {
	if mode := os.Getenv("RESCRATCH_TEST_SCHEDULE_MAIN"); mode != "" {
		flag.CommandLine = flag.NewFlagSet("rescratch-schedule", flag.ExitOnError)
		os.Args = []string{"rescratch-schedule", "-sync-url", "http://sync.example:8091"}
		if mode == "range" {
			os.Args = append(os.Args, "-start-id", "100")
		}
		main()
		return
	}
	for _, tc := range []struct {
		mode    string
		wantErr string
	}{
		{"fixed list", "-request-id is required"},
		{"range", "start-id and end-id must be provided together"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandWarnsInsecureHTTP$")
			cmd.Env = append(os.Environ(), "RESCRATCH_TEST_SCHEDULE_MAIN="+tc.mode)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || !strings.Contains(stderr.String(), tc.wantErr) {
				t.Fatalf("Schedule validation: %v\nstdout: %s\nstderr: %s", err, &stdout, &stderr)
			}
			got := stderr.String()
			if strings.Count(got, "private endpoint uses plain HTTP") != 1 ||
				!strings.Contains(got, "service=sync") || !strings.Contains(got, "http://sync.example:8091") {
				t.Fatalf("want one Sync HTTP warning before validation\nstdout: %s\nstderr: %s", &stdout, &stderr)
			}
		})
	}
}

func TestAnyFlagSetDetectsExplicitDefault(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	ids := flags.String("ids", defaultIDs, "")
	flags.String("request-id", "", "")
	if err := flags.Parse([]string{"-ids", defaultIDs}); err != nil || *ids != defaultIDs {
		t.Fatal(err)
	}
	if !anyFlagSet(flags, "ids", "request-id") || anyFlagSet(flags, "sha256-file") {
		t.Fatal("explicit default flag was not detected")
	}
}

func TestScheduleRejectsInvalidListBeforeSubmit(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", "test-schedule-file-token")
	if err := os.Mkdir("config", 0700); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !acknowledgeSubmission(t, w, r) {
			t.Error("invalid submission reached the Sync run endpoint")
		}
	}))
	defer s.Close()
	if err := schedule(s.URL, defaultIDs, "", ""); err == nil || !strings.Contains(err.Error(), "request-id") {
		t.Fatalf("missing request ID: %v", err)
	}
	if err := schedule(s.URL, defaultIDs, "", "fixed"); !os.IsNotExist(err) {
		t.Fatalf("missing ID list: %v", err)
	}
	var ids strings.Builder
	for id := 1; id <= 1001; id++ {
		fmt.Fprintln(&ids, id)
	}
	list := []byte(ids.String())
	if err := os.WriteFile(defaultIDs, list, 0600); err != nil {
		t.Fatal(err)
	}
	if err := schedule(s.URL, defaultIDs, "", "fixed"); !os.IsNotExist(err) {
		t.Fatalf("missing checksum: %v", err)
	}
	if err := os.WriteFile("config/m1-project-ids.sha256", []byte(fmt.Sprintf("%x", sha256.Sum256(list))), 0600); err != nil {
		t.Fatal(err)
	}
	if err := schedule(s.URL, defaultIDs, "", "fixed"); err == nil || !strings.Contains(err.Error(), "1000 IDs") {
		t.Fatalf("accepted oversized bundled list: %v", err)
	}
}

func TestScheduleSubmissionErrors(t *testing.T) {
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", "test-schedule-file-token")
	list := filepath.Join(t.TempDir(), "ids.txt")
	if err := os.WriteFile(list, []byte("1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	runID := uuid.New()
	for _, test := range []struct {
		name       string
		failAction api.SubmissionAction
		wantStatus api.SubmissionStatus
		wantCode   string
		wantError  string
	}{
		{"prepare failed", api.SubmissionSend, api.SubmissionFailed, "SUBMISSION_PREPARE_FAILED", "prepare Schedule submission"},
		{"accepted but recording failed", api.SubmissionFinish, api.SubmissionAccepted, "", runID.String()},
	} {
		t.Run(test.name, func(t *testing.T) {
			finishes := make(chan api.SubmissionUpdate, 2)
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == api.RunsPath {
					if test.failAction == api.SubmissionSend {
						t.Error("run submitted after failing to mark the submission")
					}
					w.WriteHeader(http.StatusAccepted)
					_ = json.NewEncoder(w).Encode(api.Run{RunID: runID, Status: "running", ProjectCount: 1})
					return
				}
				var update api.SubmissionUpdate
				if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if update.Action == api.SubmissionFinish {
					finishes <- update
				}
				if update.Action == test.failAction {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
			}))
			defer endpoint.Close()
			if err := schedule(endpoint.URL, list, "", "test"); err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("schedule error = %v, want %q", err, test.wantError)
			}
			if len(finishes) != 1 {
				t.Fatalf("finish calls = %d, want 1", len(finishes))
			}
			finish := <-finishes
			if finish.Status != test.wantStatus || finish.ErrorCode != test.wantCode ||
				test.wantStatus == api.SubmissionAccepted && (finish.RunID == nil || *finish.RunID != runID) {
				t.Fatalf("finish = %+v", finish)
			}
		})
	}
}

func TestScheduleRecordsSIGTERM(t *testing.T) {
	if endpoint := os.Getenv("RESCRATCH_TEST_SIGNAL_ENDPOINT"); endpoint != "" {
		if err := schedule(endpoint, os.Getenv("RESCRATCH_TEST_SIGNAL_LIST"), "", "interrupted"); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted schedule error = %v", err)
		}
		return
	}
	if runtime.GOOS == "windows" {
		t.Skip("sending SIGTERM to a subprocess requires Unix signals")
	}
	list := filepath.Join(t.TempDir(), "ids.txt")
	if err := os.WriteFile(list, []byte("1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sending := make(chan struct{})
	finished := make(chan api.SubmissionUpdate, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var update api.SubmissionUpdate
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch update.Action {
		case api.SubmissionSend:
			close(sending)
			<-r.Context().Done()
			return
		case api.SubmissionFinish:
			finished <- update
		}
		_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
	}))
	defer endpoint.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestScheduleRecordsSIGTERM$")
	cmd.Env = append(os.Environ(), "RESCRATCH_TEST_SIGNAL_ENDPOINT="+endpoint.URL,
		"RESCRATCH_TEST_SIGNAL_LIST="+list, "RESCRATCH_SCHEDULE_TOKEN=test-schedule-file-token")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-sending:
	case err := <-done:
		t.Fatalf("Schedule exited before send: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case finish := <-finished:
		if finish.Status != api.SubmissionFailed || finish.ErrorCode != "SCHEDULE_INTERRUPTED" {
			t.Fatalf("finish = %+v", finish)
		}
	default:
		t.Fatal("Schedule did not record the interruption")
	}
}

func acknowledgeSubmission(t *testing.T, w http.ResponseWriter, r *http.Request) bool {
	t.Helper()
	if r.URL.Path != api.ScheduleSubmissionsPath {
		return false
	}
	var update api.SubmissionUpdate
	if err := json.NewDecoder(r.Body).Decode(&update); err != nil || r.Method != http.MethodPost {
		t.Errorf("invalid submission update: %v", err)
	}
	_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
	return true
}
