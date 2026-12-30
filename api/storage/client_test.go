package storage

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStorageClientRepoUpdateAndKodoUpload(t *testing.T) {
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/internal/v1/repos" && r.Method == http.MethodPost:
			if r.Header.Get("Authorization") != "Bearer storage-token" {
				t.Fatalf("missing Storage authorization")
			}
			var in struct {
				Metadata json.RawMessage `json:"metadata"`
			}
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Metadata) == 0 {
				t.Fatalf("create body: %v", err)
			}
			_ = json.NewEncoder(w).Encode(Repo{RepoID: "scratch-84001", KodoURL: server.URL + "/kodo/"})
			return
		case r.URL.Path == "/internal/v1/repos/scratch-84001" && r.Method == http.MethodGet:
			if r.Header.Get("Authorization") != "Bearer storage-token" {
				t.Fatalf("missing Storage authorization")
			}
			_ = json.NewEncoder(w).Encode(Repo{RepoID: "scratch-84001", KodoURL: server.URL + "/kodo/"})
			return
		case r.URL.Path == "/internal/v1/repos/scratch-84001/operations/op-1" && r.Method == http.MethodPut:
			if r.Header.Get("Authorization") != "Bearer storage-token" {
				t.Fatalf("missing Storage authorization")
			}
			_ = json.NewEncoder(w).Encode(UpdateResponse{OperationID: "op-1", CommitID: "commit-1"})
			return
		case r.URL.Path == "/kodo/project.json":
			if r.Header.Get("Authorization") != "" {
				t.Fatal("sent Storage bearer token to Kodo")
			}
			data, _ := io.ReadAll(r.Body)
			if string(data) != "{}" || r.ContentLength != 2 {
				t.Fatalf("upload body=%q length=%d", data, r.ContentLength)
			}
			w.WriteHeader(http.StatusCreated)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "storage-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateRepo(t.Context(), json.RawMessage(`{"id":84001}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdateRepo(t.Context(), "scratch-84001", UpdateRequest{OperationID: "op-1", Files: []File{{Path: "project.json", SHA256: "abc", Size: 2}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.UploadArchiveFile(t.Context(), "scratch-84001", "project.json", strings.NewReader("{}"), 2); err != nil {
		t.Fatal(err)
	}
}

func TestStorageClientTypedError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"REF_CONFLICT","message":"head changed"}`))
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "storage-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetRepo(t.Context(), "repo")
	if err == nil || !strings.Contains(err.Error(), "REF_CONFLICT") {
		t.Fatalf("error = %v", err)
	}
}
