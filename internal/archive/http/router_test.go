package archivehttp

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRepoIDWithoutStorage(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	h, err := NewArchive(storage.NewWorkCatalog(db, nil), nil, nil, nil, "sync", "reader")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", CatalogPrefix+"1/sync-state?view=repo", nil)
	req.Header.Set("Authorization", "Bearer sync")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var fields map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &fields); err != nil || len(fields) != 2 || fields["projectId"] != float64(1) || fields["repoId"] != "scratch-1" {
		t.Fatalf("unexpected repo response: %s", w.Body)
	}
}

func TestProjectStateConnectionTimeout(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h, err := NewArchive(storage.NewWorkCatalog(db, nil), nil, nil, nil, "sync", "reader")
	if err != nil {
		t.Fatal(err)
	}

	// 占住唯一连接，使状态查询在等待连接时达到请求期限。
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "GET", CatalogPrefix+"1/sync-state", nil)
	req.Header.Set("Authorization", "Bearer sync")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 503 {
		t.Fatalf("status %d, body %s", w.Code, w.Body)
	}
	assertJSONFields(t, w.Body.Bytes(), map[string]string{"code": `"STORAGE_UNAVAILABLE"`})
}

func TestReaderToken(t *testing.T) {
	for _, token := range []string{"sync", "", "bad token"} {
		if _, err := NewArchive(nil, nil, nil, nil, "sync", token); err == nil {
			t.Fatalf("accepted reader token %q", token)
		}
	}
	h, err := NewArchive(nil, nil, nil, nil, "sync", "reader")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"PUT", CatalogPrefix + "123/publications/first", 403},
		{"GET", InternalPrefix + "private/objects/first", 403},
		{"GET", CatalogPrefix + "123/publications/bad.id", 400},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer reader")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, w.Code, w.Body)
		}
		if tc.status == 403 {
			assertJSONFields(t, w.Body.Bytes(), map[string]string{"code": `"PERMISSION_DENIED"`})
		}
	}
}

func TestReadLegacyReceipts(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	h, err := NewArchive(storage.NewWorkCatalog(db, nil), nil, nil, nil, "sync-token", "reader")
	if err != nil {
		t.Fatal(err)
	}
	// Seed the digests from the old Git Server. Generating them with the
	// current server would also pass if both sides of the test drifted together.
	for _, tc := range []struct{ name, digest string }{
		{"first-publication", "e6a99e98097b4a65eee41b56a1ea3a0d1931a648464287ab011d498e7ec08c8b"},
		{"reuse-publication", "a220196c37a96e21f14f1c0bc3e73440fa5f5de374de6acd27cf3d552e80e6fd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(t.Context(), `INSERT INTO mirror.catalog_publication_operations
				(publisher_id,publication_id,project_id,request_sha256,receipt_json)
				VALUES ('sync',$1,7,$2,jsonb_build_object('publicationId',$1::text,'projectId',7,
					'repoId','scratch-7','collectionStatus','complete','commitId','c7','historyId',42))`, tc.name, tc.digest)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("GET", CatalogPrefix+"7/publications/"+tc.name, nil)
			req.Header.Set("Authorization", "Bearer sync-token")
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != 200 {
				t.Fatalf("replay returned %d: %s", w.Code, w.Body)
			}
			assertJSONFields(t, w.Body.Bytes(), map[string]string{
				"publicationId": strconv.Quote(tc.name), "commitId": `"c7"`, "historyId": "42",
			})
		})
	}
}

func assertJSONFields(t *testing.T, raw []byte, want map[string]string) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for key, value := range want {
		if string(fields[key]) != value {
			t.Errorf("field %s = %s, want %s", key, fields[key], value)
		}
	}
}
