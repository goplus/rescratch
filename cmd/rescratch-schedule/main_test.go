package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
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
