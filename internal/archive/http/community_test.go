package archivehttp_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"image"
	"image/png"
	"net/http/httptest"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestExampleAuthorAndCommentPages(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	if _, err := db.Exec(`INSERT INTO mirror.projects(project_id,author_user_id,author_username,status_since,first_seen_at,last_observed_at)
 VALUES(100,22,'creator',now(),now(),now()),(101,23,'other',now(),now(),now())`); err != nil {
		t.Fatal(err)
	}
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	defer objects.Close()
	handler, err := archivehttp.NewHandlerWithReader(storage.NewCatalog(db, objects), objects, "publisher", "", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client := api.RepositoryClient{Client: server.Client(), BaseURL: server.URL, Token: "publisher", MaxObjectBytes: 1 << 20}
	reader := client
	reader.Token = "reader"
	now := time.Now().UTC()
	roots := api.CommentPage{Items: []api.Comment{{CommentID: 501, UserID: 21, Username: "reader", Content: "第三关怎么过？", CreatedAt: now}, {}}}
	var count int
	for i := 0; i < 2; i++ {
		result, err := client.SaveCommentPage(ctx, 100, roots)
		if err != nil || result.Added != 1-i || result.Duplicate != i || result.Skipped != 1 || len(result.MissingAvatarUserIDs) != 1 || result.MissingAvatarUserIDs[0] != 21 {
			t.Fatalf("page %d: %+v %v", i, result, err)
		}
	}
	if _, err := reader.SaveCommentPage(ctx, 100, roots); err == nil {
		t.Fatal("reader wrote comments")
	}
	if _, err := client.SaveCommentPage(ctx, 100, api.CommentPage{Items: make([]api.Comment, 41)}); err == nil {
		t.Fatal("oversize page")
	}
	a := api.Author{UserID: 22, Username: "creator", Avatar: []byte("not an image")}
	if _, err := client.SaveAuthor(ctx, 101, a); err == nil {
		t.Fatal("accepted mismatched author")
	}
	if _, err := client.SaveAuthor(ctx, 100, a); err == nil {
		t.Fatal("accepted invalid avatar")
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	a.Avatar = buf.Bytes()
	if _, err := client.SaveAuthor(ctx, 100, a); err != nil {
		t.Fatal(err)
	}
	if err := client.SaveCommenterAvatar(ctx, 101, 21, buf.Bytes()); err == nil {
		t.Fatal("accepted unrelated commenter")
	}
	if err := reader.SaveCommenterAvatar(ctx, 100, 21, buf.Bytes()); err == nil {
		t.Fatal("reader wrote avatar")
	}
	if err := client.SaveCommenterAvatar(ctx, 100, 21, buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if result, err := client.SaveAuthor(ctx, 100, api.Author{UserID: 22, Username: "creator"}); err != nil || result.MissingAvatar {
		t.Fatalf("avatar not reused: %+v %v", result, err)
	}
	if result, err := client.SaveCommentPage(ctx, 100, roots); err != nil || result.Duplicate != 1 || len(result.MissingAvatarUserIDs) != 0 {
		t.Fatalf("replay: %+v %v", result, err)
	}
	var username, kind string
	if err := db.QueryRow(`SELECT username,blob_kind FROM mirror.users u JOIN mirror.blobs b ON b.blob_id=u.avatar_blob_id WHERE u.user_id=22`).Scan(&username, &kind); err != nil || username != "creator" || kind != "avatar" {
		t.Fatalf("profile: %q %q %v", username, kind, err)
	}
	if data, ok, err := reader.Read(ctx, "scratch-100", fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))); err != nil || !ok || !bytes.Equal(data, buf.Bytes()) {
		t.Fatalf("avatar read: %v %v", ok, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unexpected versions: %d %v", count, err)
	}
}
