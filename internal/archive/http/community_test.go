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
	if result, err := client.SaveCommentPage(ctx, 100, roots); err != nil || result != (api.PageResult{Added: 1, Skipped: 1}) {
		t.Fatalf("roots: %+v %v", result, err)
	}
	replies := api.CommentPage{ParentID: 501, Items: []api.Comment{
		{CommentID: 502, ParentID: 501, UserID: 22, Username: "creator", ReplyToUserID: 21, Content: "试试先按下开关。", CreatedAt: now},
		{CommentID: 503, ParentID: 501, UserID: 21, Username: "reader", ReplyToUserID: 22, Content: "过关了，谢谢！", CreatedAt: now}}}
	if _, err := client.SaveCommentPage(ctx, 101, replies); err == nil {
		t.Fatal("accepted a root from another project")
	}
	if _, err := reader.SaveCommentPage(ctx, 100, replies); err == nil {
		t.Fatal("reader wrote replies")
	}
	broken := api.CommentPage{ParentID: 501, Items: []api.Comment{replies.Items[0], {ParentID: 502}}}
	if _, err := client.SaveCommentPage(ctx, 100, broken); err == nil {
		t.Fatal("accepted mixed discussion")
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM mirror.users`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("partial page persisted: %d %v", count, err)
	}
	if result, err := client.SaveCommentPage(ctx, 100, replies); err != nil || result.Added != 2 {
		t.Fatalf("replies: %+v %v", result, err)
	}
	if _, err := client.SaveCommentPage(ctx, 100, api.CommentPage{ParentID: 502, Items: []api.Comment{}}); err == nil {
		t.Fatal("accepted nested parent")
	}
	a := api.Author{UserID: 22, Username: "creator", Bio: new(""), Avatar: []byte("not an image")}
	if err := client.SaveAuthor(ctx, 101, a); err == nil {
		t.Fatal("accepted mismatched author")
	}
	if err := client.SaveAuthor(ctx, 100, a); err == nil {
		t.Fatal("accepted invalid avatar")
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	a.Avatar = buf.Bytes()
	a.Bio = new("later")
	if err := client.SaveAuthor(ctx, 100, a); err != nil {
		t.Fatal(err)
	}
	if result, err := client.SaveCommentPage(ctx, 100, replies); err != nil || result.Duplicate != 2 {
		t.Fatalf("replay: %+v %v", result, err)
	}
	var bio, kind string
	if err := db.QueryRow(`SELECT bio,blob_kind FROM mirror.users u JOIN mirror.blobs b ON b.blob_id=u.avatar_blob_id WHERE u.user_id=22`).Scan(&bio, &kind); err != nil || bio != "" || kind != "avatar" {
		t.Fatalf("profile: %q %q %v", bio, kind, err)
	}
	if data, ok, err := reader.Read(ctx, "scratch-100", fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))); err != nil || !ok || !bytes.Equal(data, buf.Bytes()) {
		t.Fatalf("avatar read: %v %v", ok, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unexpected versions: %d %v", count, err)
	}
}
