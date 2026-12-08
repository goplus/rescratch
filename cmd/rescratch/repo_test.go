package main

import (
	"bytes"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestStandaloneRepository(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	t.Cleanup(func() { objects.Close() })
	handler, err := archivehttp.NewStorageHandler(objects, "test-token", []string{"demo"})
	if err != nil {
		t.Fatal(err)
	}
	var loseReceipt, corruptDownload atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Query().Get("path") == "hello #.txt" && corruptDownload.Swap(false) {
			_, _ = w.Write([]byte("broken"))
			return
		}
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
	remove := func(path string) {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(args ...string) {
		t.Helper()
		if err := run(t.Context(), args, &bytes.Buffer{}); err == nil {
			t.Fatalf("%v unexpectedly succeeded", args)
		}
	}
	firstDir, secondDir := t.TempDir(), t.TempDir()
	t.Chdir(firstDir)
	reject("status")
	call("repo", "create", "demo")
	call("init", "--repo", "demo")
	call("pull")
	if got := call("ls"); got != "" {
		t.Fatalf("empty repo: %q", got)
	}
	reject("init", "--repo", "demo")
	reject("repo", "cat", "absent")
	reject("push", "-m", " ")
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
	corruptDownload.Store(true)
	reject("pull")
	// The new "empty" file was staged first. Neither file changes until the entire snapshot verifies.
	if _, err := os.Stat("empty"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("partly installed snapshot: %v", err)
	}
	if data, err := os.ReadFile("hello #.txt"); err != nil || string(data) != "first" {
		t.Fatalf("corrupt read replaced working file: %q %v", data, err)
	}
	call("pull")
	if got := call("status"); got != "" {
		t.Fatalf("dirty after pull: %s", got)
	}
	// The remote replaces a tracked file with a directory and later reverses it.
	// A local edit or an untracked child must survive either transition.
	t.Chdir(firstDir)
	remove("empty")
	if err := os.Mkdir("empty", 0755); err != nil {
		t.Fatal(err)
	}
	put("empty/child", "nested")
	if got := call("status"); !strings.Contains(got, "D empty\n") {
		t.Fatalf("status %q", got)
	}
	call("push", "-m", "nest file")
	t.Chdir(secondDir)
	put("empty", "local change")
	reject("pull")
	put("empty", "")
	call("pull")
	put("empty/notes", "personal")
	t.Chdir(firstDir)
	remove("empty/child")
	remove("empty")
	put("empty", "flattened")
	final := call("push", "-m", "flatten directory")
	if replay := call("push", "-m", "no changes"); replay != final {
		t.Fatalf("no-change push %q vs %q", replay, final)
	}
	t.Chdir(secondDir)
	reject("pull")
	data, err = os.ReadFile("empty/notes")
	if err != nil || string(data) != "personal" {
		t.Fatalf("untracked data %q: %v", data, err)
	}
	remove("empty/notes")
	call("pull")
	if got := call("repo", "cat", "empty"); got != "flattened" {
		t.Fatalf("file %q", got)
	}
	t.Chdir(firstDir)
	remove("empty")
	latest := strings.TrimSpace(call("push", "-m", "delete tracked file"))
	t.Chdir(secondDir)
	call("pull")
	if _, err := os.Stat("empty"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("tracked file survived remote delete: %v", err)
	}
	// On case-insensitive filesystems, protect the untracked alias and still allow a tracked rename.
	put("readme.txt", "local text")
	if _, err := os.Stat("README.TXT"); err == nil {
		t.Chdir(firstDir)
		put("README.TXT", "remote text")
		call("push", "-m", "add README")
		t.Chdir(secondDir)
		reject("pull")
		if data, err := os.ReadFile("readme.txt"); err != nil || string(data) != "local text" {
			t.Fatalf("untracked alias changed: %q %v", data, err)
		}
		remove("readme.txt")
		call("pull")

		t.Chdir(firstDir)
		remove("README.TXT")
		put("readme.txt", "renamed text")
		latest = strings.TrimSpace(call("push", "-m", "rename README"))
		t.Chdir(secondDir)
		call("pull")
		if status := call("status"); status != "" {
			t.Fatalf("working tree after case-only rename: %q", status)
		}
		if data, err := os.ReadFile("readme.txt"); err != nil || string(data) != "renamed text" {
			t.Fatalf("case-only rename: %q %v", data, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	t.Run("init from the existing remote head", func(t *testing.T) {
		t.Chdir(t.TempDir())
		put("hello #.txt", "keep local work")
		reject("init", "--repo", "demo")
		if got, err := os.ReadFile("hello #.txt"); err != nil || string(got) != "keep local work" {
			t.Fatalf("init overwrote an existing file: %q, %v", got, err)
		}
		remove("hello #.txt")
		call("init", "--repo", "demo")
		if status := call("status"); status != "" {
			t.Fatalf("initialized worktree has changes: %q", status)
		}
		if got := strings.TrimSpace(call("push", "-m", "unchanged")); got != latest {
			t.Fatalf("unchanged push = %s, want %s", got, latest)
		}
		put("hello #.txt", "edited after init")
		pushed := strings.TrimSpace(call("push", "-m", "edit after init"))
		var parent string
		if err := db.QueryRow("SELECT parent_commit_id FROM mirror.repository_commits WHERE repo_id='demo' AND commit_id=$1", pushed).Scan(&parent); err != nil || parent != latest {
			t.Fatalf("parent of %s = %s, want %s (%v)", pushed, parent, latest, err)
		}
	})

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
