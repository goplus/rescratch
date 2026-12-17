package upstream

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/archive"
)

func TestUserURLKeepsUsernameInOneSegment(t *testing.T) {
	s := Scratch{Config: Config{Endpoints: Endpoints{Metadata: "https://example.org/projects"}}}
	got, err := s.userURL("reader%2Fname")
	if err != nil || got != "https://example.org/users/reader%252Fname" {
		t.Fatalf("user URL = %q, %v", got, err)
	}
}

func TestPublicDiscussionMapping(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RequestURI() {
		case "/projects/100":
			io.WriteString(w, `{"id":100,"public":true,"author":{"id":22,"username":"creator","profile":{"images":{"90x90":"https://cdn2.scratch.mit.edu/get_image/user/22_90x90.png?v=1"}}}}`)
		case "/users/creator/projects/100/comments?limit=40&offset=0":
			io.WriteString(w, `[{"id":501,"visibility":"visible","author":{"id":21,"username":"reader","image":"https://cdn2.scratch.mit.edu/get_image/user/21_60x60.png"},"content":"question","datetime_created":"2026-01-01T00:00:00Z"},{"id":502,"visibility":"hidden","content":"hidden text"},{"id":503,"parent_id":501,"visibility":"visible","content":"reply"}]`)
		case "/users/creator/projects/100/comments?limit=40&offset=40":
			w.WriteHeader(503)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	key := RequestKey{Project: 100}
	var attempts []api.EndpointKind
	s := New(Config{Client: server.Client(), Gate: noopGate{}, Attempts: 3, MaxBytes: 1 << 20, Endpoints: Endpoints{Metadata: server.URL + "/projects"}}, func(_ context.Context, a RequestAttempt) error {
		attempts = append(attempts, a.EndpointKind)
		return nil
	})
	ctx := t.Context()
	meta, _, err := s.Metadata(ctx, key)
	var snapshot MetadataSnapshot
	if err != nil || meta == nil || json.Unmarshal(meta.Snapshot, &snapshot) != nil || !snapshot.Author.AvatarAvailable || snapshot.Author.Username == nil || *snapshot.Author.Username != "creator" || strings.Contains(string(meta.Snapshot), "scratch.mit.edu") {
		t.Fatalf("unexpected metadata: %v", err)
	}
	roots, err := s.Comments(ctx, key, "creator", 0)
	if err != nil || len(roots) != 3 || roots[2] != (api.Comment{}) || roots[0].UserID != 21 || roots[0].CreatedAt.IsZero() || roots[1] != (api.Comment{}) {
		t.Fatalf("root mapping: %+v %v", roots, err)
	}
	if _, err := s.Comments(ctx, key, "creator", 40); err == nil {
		t.Fatal("expected second page failure")
	}
	if len(attempts) != 3 || attempts[0] != api.EndpointMetadata || attempts[1] != api.EndpointComments || attempts[2] != api.EndpointComments {
		t.Fatalf("audit: %v", attempts)
	}
}

func TestRejectInvalidMetadataAvatar(t *testing.T) {
	for _, raw := range []string{
		`{}`,
		`{"images":{"90x90":42}}`,
		`{"images":{"90x90":"http://uploads.scratch.mit.edu/get_image/user/22_90x90.png"}}`,
		`{"images":{"90x90":"https://example.org/get_image/user/22_90x90.png"}}`,
		`{"images":{"90x90":"https://cdn2.scratch.mit.edu/get_image/user/23_90x90.png"}}`,
	} {
		if avatarAvailable(22, json.RawMessage(raw)) {
			t.Errorf("accepted invalid avatar %s", raw)
		}
	}
}
