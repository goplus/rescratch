package archivehttp_test

import (
	"bytes"
	"context"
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

type authorDeadlineProbe struct {
	*storage.Service
}

func (authorDeadlineProbe) SaveAuthor(ctx context.Context, _ int64, _ api.Author) (api.AuthorResult, error) {
	deadline, ok := ctx.Deadline()
	if remaining := time.Until(deadline); !ok || remaining <= 10*time.Second || remaining >= 30*time.Second {
		return api.AuthorResult{}, fmt.Errorf("unexpected author deadline: %v", remaining)
	}
	return api.AuthorResult{}, nil
}

func TestAuthorUploadDeadline(t *testing.T) {
	h, err := archivehttp.NewArchive(authorDeadlineProbe{}, nil, nil, nil, "publisher", "reader")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client := api.RepositoryClient{Client: server.Client(), BaseURL: server.URL, Token: "publisher"}
	if _, err := client.SaveAuthor(t.Context(), 100, api.Author{UserID: 22, Username: "creator", Avatar: []byte{1}}); err != nil {
		t.Fatal(err)
	}
}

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
	objects := storage.NewObjects(db, backend)
	defer objects.Close()
	handler, err := archivehttp.NewArchive(storage.NewWorkCatalog(db, objects), objects, storage.Works{DB: db}, nil, "publisher", "reader")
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
	// 同一操作重试必须保留首次计数，换作品或改内容不能覆盖原回执。
	keyed := api.CommentPage{OperationID: "92b9401b-26c5-46a8-bb2e-1c2c77ab8f16", Items: []api.Comment{roots.Items[0]}}
	for range 2 {
		if saved, err := client.SaveCommentPage(ctx, 101, keyed); err != nil || saved.Added != 1 || saved.Duplicate != 0 {
			t.Fatal(saved, err)
		}
	}
	if _, err := client.SaveCommentPage(ctx, 100, keyed); err == nil {
		t.Fatal("分页操作号被用于另一作品")
	}
	keyed.Items[0].Content = "changed"
	if _, err := client.SaveCommentPage(ctx, 101, keyed); err == nil {
		t.Fatal("同一分页操作被修改")
	}
	keyed.OperationID = "not-valid"
	if _, err := client.SaveCommentPage(ctx, 101, keyed); err == nil {
		t.Fatal("接受了非法分页编号")
	}
	var count int
	for i := 0; i < 2; i++ {
		result, err := client.SaveCommentPage(ctx, 100, roots)
		if err != nil || result.Added != 1-i || result.Duplicate != i || result.Skipped != 1 {
			t.Fatalf("page %d: %+v %v", i, result, err)
		}
	}
	first := roots.Items[0]
	first.CommentID = 502
	first.Content = "line 1, \"hello\"\n第二行"
	duplicate := first
	duplicate.Content = "duplicate"
	other := first
	other.CommentID, other.UserID, other.Username = 503, 31, "another"
	batch := api.CommentPage{Items: []api.Comment{first, duplicate, other, roots.Items[0], {}}}
	if result, err := client.SaveCommentPage(ctx, 100, batch); err != nil || result != (api.PageResult{Added: 2, Duplicate: 2, Skipped: 1}) {
		t.Fatalf("batch: %+v %v", result, err)
	}
	var body string
	var created time.Time
	if err := db.QueryRow(`SELECT content,created_at FROM mirror.comments WHERE project_id=100 AND comment_id=502`).Scan(&body, &created); err != nil || body != first.Content || created.Sub(now).Abs() > time.Microsecond {
		t.Fatalf("stored comment: %q %v %v", body, created, err)
	}
	if result, err := client.SaveCommentPage(ctx, 100, api.CommentPage{Items: []api.Comment{}}); err != nil || result != (api.PageResult{}) {
		t.Fatalf("empty: %+v %v", result, err)
	}
	if _, err := db.Exec(`ALTER TABLE mirror.comments ADD CONSTRAINT reject_test_comment CHECK (comment_id <> 505)`); err != nil {
		t.Fatal(err)
	}
	other.CommentID, other.UserID = 505, 32
	if _, err := client.SaveCommentPage(ctx, 100, api.CommentPage{Items: []api.Comment{other}}); err == nil {
		t.Fatal("expected failed comment insert")
	}
	if err := db.QueryRow(`SELECT count(*) FROM mirror.users WHERE user_id=32`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("user not rolled back: %d %v", count, err)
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
	if result, err := client.SaveAuthor(ctx, 100, api.Author{UserID: 22, Username: "creator"}); err != nil || !result.MissingAvatar {
		t.Fatalf("missing avatar after failed upload: %+v %v", result, err)
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	a.Avatar = buf.Bytes()
	if _, err := client.SaveAuthor(ctx, 100, a); err != nil {
		t.Fatal(err)
	}
	var before, after string
	identity := `SELECT xmin::text FROM mirror.users WHERE user_id=22`
	if err := db.QueryRow(identity).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if result, err := client.SaveAuthor(ctx, 100, api.Author{UserID: 22, Username: "creator"}); err != nil || result.MissingAvatar {
		t.Fatalf("avatar not reused: %+v %v", result, err)
	}
	if err := db.QueryRow(identity).Scan(&after); err != nil || before != after {
		t.Fatalf("unchanged author rewritten: %v", err)
	}
	if _, err := client.SaveAuthor(ctx, 101, a); err == nil {
		t.Fatal("accepted existing author for another project")
	}
	if result, err := client.SaveCommentPage(ctx, 100, roots); err != nil || result.Duplicate != 1 {
		t.Fatalf("replay: %+v %v", result, err)
	}
	var username, kind string
	if err := db.QueryRow(`SELECT username,blob_kind FROM mirror.users u JOIN mirror.blobs b ON b.blob_id=u.avatar_blob_id WHERE u.user_id=22`).Scan(&username, &kind); err != nil || username != "creator" || kind != "avatar" {
		t.Fatalf("profile: %q %q %v", username, kind, err)
	}
	if _, err := db.Exec(`UPDATE mirror.projects SET author_username='renamed' WHERE project_id=100`); err != nil {
		t.Fatal(err)
	}
	if result, err := client.SaveAuthor(ctx, 100, api.Author{UserID: 22, Username: "renamed"}); err != nil || result.MissingAvatar {
		t.Fatalf("renamed author: %+v %v", result, err)
	}
	if err := db.QueryRow(`SELECT username FROM mirror.users WHERE user_id=22`).Scan(&username); err != nil || username != "renamed" {
		t.Fatalf("username: %q %v", username, err)
	}
	if data, ok, err := reader.Read(ctx, "scratch-100", fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))); err != nil || !ok || !bytes.Equal(data, buf.Bytes()) {
		t.Fatalf("avatar read: %v %v", ok, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("unexpected versions: %d %v", count, err)
	}
}
