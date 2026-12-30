package collect

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

func TestRepairThumbnailValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		data  []byte
		valid bool
	}{
		{"svg", []byte(`<svg xmlns="http://www.w3.org/2000/svg"/>`), true},
		{"unknown", []byte("BM\x00\x00\x00\x00"), true},
		{"truncated", []byte("\x89PNG\r\n\x1a\n"), false},
		{"DTD", []byte(`<!DOCTYPE svg><svg xmlns="http://www.w3.org/2000/svg"/>`), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/123_480x360.png" {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				_, _ = w.Write(tc.data)
			}))
			defer server.Close()
			var audit []scratch.RequestAttempt
			client := scratch.New(scratch.Config{Client: server.Client(), Gate: &testGate{}, Attempts: 1, MaxBytes: 1024,
				Endpoints: scratch.Endpoints{Thumbnail: server.URL}}, func(_ context.Context, a scratch.RequestAttempt) error {
				audit = append(audit, a)
				return nil
			})
			archive := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
			worker := Worker{collector: Collector{Scratch: client, Archive: archive}}
			ref := archiveapi.Object(objectOf(tc.data))
			body, err := json.Marshal(archiveapi.Publication{RepoID: "scratch-123", Thumbnail: &ref})
			if err != nil {
				t.Fatal(err)
			}
			ok, err := worker.repairObjects(t.Context(), scratch.RequestKey{Project: 123}, body)
			if err != nil || ok != tc.valid || len(audit) != 1 || audit[0].Succeeded != tc.valid {
				t.Fatalf("repair=%v err=%v audit=%+v", ok, err, audit)
			}
			if tc.valid {
				if !bytes.Equal(archive.sha[ref.SHA256], tc.data) {
					t.Fatal("restored bytes differ")
				}
			} else if len(archive.sha) != 0 || audit[0].ErrorCode == nil || *audit[0].ErrorCode != "INVALID_THUMBNAIL" {
				t.Fatal("invalid thumbnail was restored or not audited")
			}
		})
	}
}
