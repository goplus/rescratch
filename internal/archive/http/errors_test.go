package archivehttp

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/goplus/rescratch/internal/archive"
)

func TestWriteErr(t *testing.T) {
	const private = "private diagnostic"
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"ErrInvalidArgument", archive.ErrInvalidArgument, 400, "INVALID_ARGUMENT"},
		{"ErrHashMismatch", archive.ErrHashMismatch, 400, "OBJECT_HASH_MISMATCH"},
		{"ErrRepoAbsent", archive.ErrRepoAbsent, 404, "REPO_NOT_FOUND"},
		{"ErrObjectAbsent", archive.ErrObjectAbsent, 404, "OBJECT_NOT_FOUND"},
		{"ErrCommitAbsent", archive.ErrCommitAbsent, 404, "COMMIT_NOT_FOUND"},
		{"ErrFileAbsent", archive.ErrFileAbsent, 404, "FILE_NOT_FOUND"},
		{"ErrObjectRequired", archive.ErrObjectRequired, 409, "OBJECT_REQUIRED"},
		{"ErrOperationMismatch", archive.ErrOperationMismatch, 409, "OPERATION_MISMATCH"},
		{"ErrStaleHead", &archive.RefConflict{CurrentHead: new("head")}, 409, "REF_CONFLICT"},
		{"ErrPublicationMismatch", archive.ErrPublicationMismatch, 409, "PUBLICATION_MISMATCH"},
		{"ErrPublicationAbsent", archive.ErrPublicationAbsent, 404, "PUBLICATION_NOT_FOUND"},
		{"ErrUnavailable", archive.ErrUnavailable, 503, "STORAGE_UNAVAILABLE"},
		{"ErrObjectUnverified", archive.ErrObjectUnverified, 503, "STORAGE_UNAVAILABLE"},
		{"Unexpected", errors.New(private), 500, "INTERNAL_ERROR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			w.Header().Set("X-Request-ID", "test-request")
			writeErr(w, fmt.Errorf("%s: %w", private, tc.err))
			var got struct {
				Code, RequestID string
				Details         map[string]string
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || got.Code != tc.code || got.RequestID != w.Header().Get("X-Request-ID") || strings.Contains(w.Body.String(), private) {
				t.Fatalf("status %d body %s", w.Code, w.Body)
			}
			if tc.name == "ErrStaleHead" {
				if len(got.Details) != 1 || got.Details["currentHead"] != "head" {
					t.Fatalf("details %v", got.Details)
				}
			} else if got.Details != nil {
				t.Fatalf("unexpected details %v", got.Details)
			}
			t.Logf("%d %s", w.Code, got.Code)
		})
	}
}
