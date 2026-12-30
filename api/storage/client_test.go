package storage

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStorageClientWrapsCurrentArchiveAPI(t *testing.T) {
	digest := strings.Repeat("a", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer archive-token" {
			t.Fatalf("missing Archive authorization")
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/catalog/projects/84001/sync-state":
			if r.URL.Query().Get("view") != "repo" {
				t.Fatalf("missing repo view: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(struct {
				ProjectID int64  `json:"projectId"`
				RepoID    string `json:"repoId"`
			}{84001, "scratch-84001"})
		case r.Method == http.MethodPut && r.URL.Path == "/internal/v1/repos/scratch-84001":
			if data, _ := io.ReadAll(r.Body); len(data) != 0 {
				t.Fatalf("EnsureRepo sent a body: %s", data)
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"repoId":"scratch-84001"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/internal/v1/repos/scratch-84001/objects/check":
			var in struct {
				Objects []ObjectQuery `json:"objects"`
			}
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Objects) != 1 || in.Objects[0].Digest != digest {
				t.Fatalf("check request: %+v, %v", in, err)
			}
			_ = json.NewEncoder(w).Encode(struct {
				Available []AvailableObject `json:"available"`
				Missing   []ObjectQuery     `json:"missing"`
			}{
				Available: []AvailableObject{{ObjectQuery: in.Objects[0], Object: Object{SHA256: digest, Size: 5}}},
			})
		case r.Method == http.MethodPut && r.URL.Path == "/internal/v1/repos/scratch-84001/objects/"+digest:
			data, _ := io.ReadAll(r.Body)
			if string(data) != "hello" || r.ContentLength != 5 || r.Header.Get("X-Content-MD5") != "md5" {
				t.Fatalf("upload request body=%q length=%d md5=%q", data, r.ContentLength, r.Header.Get("X-Content-MD5"))
			}
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodPost && r.URL.Path == "/internal/v1/repos/scratch-84001/objects/prepare":
			var in []UploadIntent
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in) != 1 || in[0].SHA256 != digest {
				t.Fatalf("prepare request: %+v, %v", in, err)
			}
			_ = json.NewEncoder(w).Encode([]UploadGrant{{State: "upload", ID: "upload-1", Endpoint: "https://upload.example", Key: "key", Token: "token"}})
		case r.Method == http.MethodPost && r.URL.Path == "/internal/v1/repos/scratch-84001/objects/complete":
			var in []UploadConfirmation
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in) != 1 || in[0].ID != "upload-1" {
				t.Fatalf("complete request: %+v, %v", in, err)
			}
			_ = json.NewEncoder(w).Encode([]UploadGrant{{State: "ready", ID: "upload-1"}})
		case r.Method == http.MethodPut && r.URL.Path == "/internal/v1/catalog/projects/84001/publications/pub-1":
			var in Publication
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.RepoID != "scratch-84001" || in.Metadata == nil || in.Metadata.ID != 84001 {
				t.Fatalf("publish request: %+v, %v", in, err)
			}
			_ = json.NewEncoder(w).Encode(Receipt{ProjectID: 84001, RepoID: "scratch-84001", PublicationID: "pub-1"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	c, err := NewClient(server.URL, "archive-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	repo, err := c.RepoID(t.Context(), 84001)
	if err != nil || repo != "scratch-84001" {
		t.Fatalf("repo ID = %q, %v", repo, err)
	}
	if err := c.EnsureRepo(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	object, found, err := c.Check(t.Context(), repo, "sha256", digest)
	if err != nil || !found || object.SHA256 != digest || object.Size != 5 {
		t.Fatalf("check = %+v, %v, %v", object, found, err)
	}
	if err := c.Upload(t.Context(), repo, Object{SHA256: digest, Size: 5}, "md5", strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	grants, err := c.PrepareUpload(t.Context(), repo, []UploadIntent{{Member: "project.json", Kind: "source", SHA256: digest, Size: 5}})
	if err != nil || len(grants) != 1 || grants[0].State != "upload" {
		t.Fatalf("prepare = %+v, %v", grants, err)
	}
	confirmed, err := c.CompleteUpload(t.Context(), repo, []UploadConfirmation{{ID: grants[0].ID}})
	if err != nil || len(confirmed) != 1 || confirmed[0].State != "ready" {
		t.Fatalf("complete = %+v, %v", confirmed, err)
	}
	metadata := &Metadata{ID: 84001}
	receipt, err := c.Publish(t.Context(), 84001, "pub-1", Publication{RepoID: repo, Metadata: metadata, Result: "ok", Status: "complete"})
	if err != nil || receipt.PublicationID != "pub-1" {
		t.Fatalf("publish = %+v, %v", receipt, err)
	}
}

func TestStorageClientPassesArchiveErrorsThrough(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"REF_CONFLICT","message":"head changed"}`))
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "archive-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.RepoID(t.Context(), 84001)
	var typed *Error
	if err == nil || !errors.As(err, &typed) || typed.Code != "REF_CONFLICT" {
		t.Fatalf("error = %v", err)
	}
}
