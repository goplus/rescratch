package upstream

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/goplus/rescratch/api/archive"
)

func TestPublicDiscussionMapping(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RequestURI() {
		case "/users/creator":
			io.WriteString(w, `{"id":22,"profile":{"bio":"","images":{"90x90":"https://cdn2.scratch.mit.edu/get_image/user/22_90x90.png"}}}`)
		case "/users/creator/projects/100/comments?limit=20&offset=0":
			io.WriteString(w, `[{"id":501,"visibility":"visible","author":{"id":21,"username":"reader"},"content":"question","datetime_created":"2026-01-01T00:00:00Z"},{"id":502,"visibility":"hidden","content":"hidden text"}]`)
		case "/users/creator/projects/100/comments/501/replies?limit=25&offset=25":
			io.WriteString(w, `[{"id":503,"parent_id":501,"visibility":"visible","author":{"id":22,"username":"creator"},"content":"answer","datetime_created":"2026-01-01T00:00:00Z"}]`)
		case "/users/creator/projects/100/comments?limit=20&offset=2":
			io.WriteString(w, `[]`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	key := RequestKey{Project: 100}
	var attempts []api.EndpointKind
	s := New(Config{Client: server.Client(), Gate: noopGate{}, Attempts: 1, MaxBytes: 1 << 20, Endpoints: Endpoints{Metadata: server.URL + "/projects"}}, func(_ context.Context, a RequestAttempt) error {
		attempts = append(attempts, a.EndpointKind)
		return nil
	})
	ctx := t.Context()
	profile, err := s.Profile(ctx, key, 22, "creator")
	if err != nil || profile.Bio == nil || *profile.Bio != "" || profile.AvatarURL != "https://uploads.scratch.mit.edu/get_image/user/22_90x90.png" {
		t.Fatalf("profile: %+v %v", profile, err)
	}
	if _, err := s.Profile(ctx, key, 23, "creator"); err == nil {
		t.Fatal("accepted profile for another user")
	}
	if _, err := s.Avatar(ctx, key, server.URL+"/get_image/user/22_90x90.png"); err == nil {
		t.Fatal("accepted untrusted avatar host")
	}
	roots, err := s.Comments(ctx, key, "creator", 0, 0)
	if err != nil || len(roots) != 2 || roots[0].ReplyCount != nil || roots[0].CreatedAt.IsZero() || roots[1].Comment != (api.Comment{}) {
		t.Fatalf("root mapping: %+v %v", roots, err)
	}
	replies, err := s.Comments(ctx, key, "creator", 501, 25)
	if err != nil || len(replies) != 1 || replies[0].ParentID != 501 || replies[0].ReplyToUserID != 0 || replies[0].UserID != 22 {
		t.Fatalf("reply mapping: %+v %v", replies, err)
	}
	if last, err := s.Comments(ctx, key, "creator", 0, 2); err != nil || len(last) != 0 {
		t.Fatalf("end: %+v %v", last, err)
	}
	if len(attempts) != 5 || attempts[0] != api.EndpointProfile || attempts[2] != api.EndpointComments || attempts[3] != api.EndpointReplies {
		t.Fatalf("audit: %v", attempts)
	}
}
