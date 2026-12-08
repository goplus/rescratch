package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	repositorytest "github.com/goplus/rescratch/api/archive/testdata"
)

func snapshotClient(t *testing.T, h http.HandlerFunc) RepositoryClient {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	return RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "local-test"}
}

func TestHeadRequiresExplicitCommitID(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		head       *string
		wantErr    bool
	}{
		{"empty main", `{"commitId":null}`, nil, false},
		{"current main", `{"commitId":"commit-1"}`, new("commit-1"), false},
		{"missing key", `{}`, nil, true},
		{"null response", `null`, nil, true},
		{"empty id", `{"commitId":""}`, nil, true},
		{"invalid id", `{"commitId":"../other"}`, nil, true},
		{"wrong type", `{"commitId":10}`, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := snapshotClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/internal/v1/repos/example/refs/heads/main" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				io.WriteString(w, tc.body)
			})
			head, err := c.Head(t.Context(), "example")
			if (err != nil) != tc.wantErr || !reflect.DeepEqual(head, tc.head) {
				t.Fatalf("unexpected head=%v, err=%v", head, err)
			}
		})
	}
}

func TestSnapshotFilesAndOpen(t *testing.T) {
	const file = "name with + & symbols.txt"
	ctx := t.Context()
	c := snapshotClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer local-test" {
			t.Error("missing repository credentials")
		}
		switch r.URL.Path {
		case "/internal/v1/repos/r/commits/fixed/files":
			json.NewEncoder(w).Encode(map[string]any{"files": []archiveapi.RepositoryFile{{Path: file, SHA256: strings.Repeat("a", 64), Size: 3}}})
		case "/internal/v1/repos/r/commits/fixed/file":
			if r.URL.Query().Get("path") != file {
				t.Errorf("unexpected file query: %s", r.URL.RawQuery)
			}
			io.WriteString(w, "abc")
		case "/internal/v1/repos/r/commits/empty/files":
			io.WriteString(w, `{"files":[]}`)
		case "/internal/v1/repos/r/commits/malformed/files":
			io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	})
	files, err := c.Files(ctx, "r", "fixed")
	if err != nil || len(files) != 1 || files[0].Path != file || files[0].Size != 3 {
		t.Fatalf("files=%v err=%v", files, err)
	}
	reader, err := c.OpenFile(ctx, "r", "fixed", file)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "abc" {
		t.Fatalf("unexpected contents %q, err=%v", data, err)
	}
	empty, err := c.Files(ctx, "r", "empty")
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("empty list=%v, err=%v", empty, err)
	}
	if files, err = c.Files(ctx, "r", "malformed"); err == nil || files != nil {
		t.Fatalf("accepted missing files: %v %v", files, err)
	}
	if reader, err := c.OpenFile(ctx, "r", "missing", file); err == nil || reader != nil {
		t.Fatalf("opened absent file: %v %v", reader, err)
	}
}

func TestSnapshotFailures(t *testing.T) {
	ctx := t.Context()
	c := snapshotClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/repos/r/refs/heads/main":
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, `{"code":"STORAGE_UNAVAILABLE"}`)
		case "/internal/v1/repos/r/commits/c/files":
			http.Redirect(w, r, "/redirect-target", http.StatusTemporaryRedirect)
		default:
			t.Errorf("unexpected outgoing request: %s", r.URL.Path)
			w.WriteHeader(http.StatusForbidden)
		}
	})
	if _, err := c.Head(ctx, "r"); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "STORAGE_UNAVAILABLE") {
		t.Fatalf("unexpected storage error: %v", err)
	}
	if _, err := c.Files(ctx, "r", "c"); err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("redirect accepted: %v", err)
	}
	if _, err := c.Files(ctx, "r", "../bad"); err == nil {
		t.Fatal("invalid commit ID accepted")
	}
	if _, err := c.OpenFile(ctx, "r", "../bad", "path"); err == nil {
		t.Fatal("invalid commit ID accepted")
	}
	if _, err := c.CommitMain(ctx, "r", "../bad", nil, nil, ""); err == nil {
		t.Fatal("invalid operation ID accepted")
	}
}

func TestCommitMainValidatesReceipt(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		status      int
		valid       bool
	}{
		{"created", `{"operationId":"op","commitId":"c"}`, 201, true},
		{"replayed", `{"operationId":"op","commitId":"c"}`, 200, true},
		{"another operation", `{"operationId":"other","commitId":"c"}`, 200, false},
		{"missing commit", `{"operationId":"op"}`, 200, false},
		{"invalid commit", `{"operationId":"op","commitId":"a/b"}`, 200, false},
		{"stale parent", `{"code":"REF_CONFLICT"}`, 409, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := snapshotClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.URL.Path != "/internal/v1/repos/r/operations/op" {
					t.Errorf("unexpected commit request: %s %s", r.Method, r.URL)
				}
				var fields map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&fields); err != nil || string(fields["expectedHead"]) != "null" || string(fields["mode"]) != `"main"` || string(fields["files"]) != "[]" {
					t.Errorf("unexpected request fields: %v, err=%v", fields, err)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.reply)
			})
			got, err := c.CommitMain(t.Context(), "r", "op", nil, []archiveapi.RepositoryFile{}, "save")
			if (err == nil) != tc.valid || tc.valid && got != "c" || !tc.valid && got != "" {
				t.Fatalf("unexpected commit=%q err=%v", got, err)
			}
		})
	}
}

func TestRepositoryProtocolExamples(t *testing.T) {
	for _, sample := range repositorytest.Exchanges {
		t.Run(sample.Name, func(t *testing.T) {
			client := snapshotClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != sample.Method || r.URL.Path != "/internal/v1/repos/r"+sample.Path {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
				}
				repositorytest.CheckJSON(t, string(body), sample.Request)
				w.WriteHeader(sample.Status)
				io.WriteString(w, sample.Response)
			})
			switch sample.Path {
			case "/objects/check":
				got, found, err := client.Check(t.Context(), "r", "sha256", repositorytest.EmptySHA)
				if err != nil || !found || got != (archiveapi.Object{SHA256: repositorytest.EmptySHA, Size: 0}) {
					t.Fatalf("check: object=%+v, found=%t, err=%v", got, found, err)
				}
			case "/operations/invalid", "/operations/stale":
				var files []archiveapi.RepositoryFile
				var parent *string
				code := "INVALID_ARGUMENT"
				if sample.Path == "/operations/stale" {
					files, parent, code = []archiveapi.RepositoryFile{}, new("older"), "REF_CONFLICT"
				}
				op := strings.TrimPrefix(sample.Path, "/operations/")
				_, err := client.CommitMain(t.Context(), "r", op, parent, files, "")
				if err == nil || !strings.Contains(err.Error(), code) {
					t.Fatalf("expected %s, got %v", code, err)
				}
			case "/operations/first":
				files := []archiveapi.RepositoryFile{{Path: "empty", SHA256: repositorytest.EmptySHA, Size: 0}}
				commit, err := client.CommitMain(t.Context(), "r", "first", nil, files, "")
				if err != nil || commit != "commit-id" {
					t.Fatalf("commit=%q err=%v", commit, err)
				}
			default:
				t.Fatal("unknown exchange")
			}
		})
	}
}
