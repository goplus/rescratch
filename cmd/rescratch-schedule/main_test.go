package main

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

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
