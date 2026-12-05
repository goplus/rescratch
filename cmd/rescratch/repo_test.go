package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/goplus/rescratch/internal/gitserver/storage"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestStandaloneRepository(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	objects, err := storage.OpenLocalObjects(storage.NewSnapshots(db), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { objects.Close() })
	handler, err := storage.NewHandler(objects, "test-token", []string{"demo"})
	if err != nil {
		t.Fatal(err)
	}
	var loseReceipt atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" && strings.Contains(r.URL.Path, "/operations/") && loseReceipt.Swap(false) {
			committed := httptest.NewRecorder()
			handler.ServeHTTP(committed, r)
			if committed.Code != http.StatusCreated {
				t.Errorf("commit %d: %s", committed.Code, committed.Body.String())
			}
			http.Error(w, "receipt unavailable", http.StatusBadGateway)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	previous := http.DefaultClient
	http.DefaultClient = server.Client()
	t.Cleanup(func() { http.DefaultClient = previous })
	t.Setenv("RESCRATCH_GIT_URL", server.URL)
	t.Setenv("RESCRATCH_STORAGE_TOKEN", "test-token")
	call := func(args ...string) string {
		t.Helper()
		var out bytes.Buffer
		if err := run(t.Context(), args, &out); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.String()
	}
	put := func(name, data string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	firstDir, secondDir := t.TempDir(), t.TempDir()
	t.Chdir(firstDir)
	call("repo", "create", "demo")
	call("init", "--repo", "demo")
	put("hello #.txt", "first")
	if status := call("status"); status != "A hello #.txt\n" {
		t.Fatalf("status %q", status)
	}
	first := strings.TrimSpace(call("push", "-m", "first revision"))
	var message string
	if err := db.QueryRow("SELECT message FROM mirror.repository_commits WHERE repo_id='demo' AND commit_id=$1", first).Scan(&message); err != nil || message != "first revision" {
		t.Fatalf("stored message = %q, %v", message, err)
	}
	t.Chdir(secondDir)
	call("init", "--repo", "demo")
	call("pull")
	if got := call("ls"); got != "hello #.txt\n" {
		t.Fatalf("ls = %q", got)
	}
	put("hello #.txt", "local edit")
	t.Chdir(firstDir)
	put("hello #.txt", "second")
	put("empty", "")
	loseReceipt.Store(true)
	if err := run(t.Context(), []string{"push", "-m", "second revision"}, &bytes.Buffer{}); err == nil {
		t.Fatal("lost receipt reported success")
	}
	call("push", "-m", "second revision")
	var commits int
	if err := db.QueryRow("SELECT count(*) FROM mirror.repository_commits WHERE repo_id='demo'").Scan(&commits); err != nil || commits != 2 {
		t.Fatalf("replayed push produced %d commits: %v", commits, err)
	}
	if got := call("repo", "cat", "hello #.txt", "--commit", first); got != "first" {
		t.Fatalf("old file = %q", got)
	}
	t.Chdir(secondDir)
	if err := run(t.Context(), []string{"pull"}, &bytes.Buffer{}); err == nil {
		t.Fatal("pull overwrote local work")
	}
	data, err := os.ReadFile("hello #.txt")
	if err != nil || string(data) != "local edit" {
		t.Fatalf("local edit = %q, %v", data, err)
	}
	put("hello #.txt", "first")
	call("pull")
	if got := call("status"); got != "" {
		t.Fatalf("dirty after pull: %s", got)
	}
	var runs int
	if err := db.QueryRow("SELECT count(*) FROM sync.collection_runs").Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("sync runs = %d, %v", runs, err)
	}
}

func TestWorktreeReservedPaths(t *testing.T) {
	for _, path := range []string{"../other", "/absolute", "x/.gIT/config", ".ReScratch/state", "folder\\child", "."} {
		if _, err := localRepoPath(path); err == nil {
			t.Errorf("accepted %s", path)
		}
	}
}
