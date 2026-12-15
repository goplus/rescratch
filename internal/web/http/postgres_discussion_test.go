package web

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestPostgreSQLDiscussion(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO mirror.repositories(repo_id) VALUES ('scratch-100');
 INSERT INTO mirror.projects(project_id,author_user_id,author_username,status,status_since,first_seen_at,last_observed_at)
 VALUES (100,22,'saved-name','active',now(),now(),now()), (101,22,'saved-name','active',now(),now(),now()),
 (200,22,'saved-name','gone',now(),now(),now()), (300,NULL,'legacy','active',now(),now(),now()),
 (400,24,'hidden','error',now(),now(),now()), (500,25,'uncollected','active',now(),now(),now());
 INSERT INTO mirror.users(user_id,username,bio) VALUES (21,'reader',NULL),(22,'creator',''),(23,'unlinked',NULL),(24,'hidden','private');
 INSERT INTO mirror.comments(project_id,comment_id,user_id,parent_id,reply_to_user_id,content,created_at) VALUES
 (100,501,21,NULL,NULL,'<b>plain text</b>','2026-12-10T10:30:00.123456Z'),
 (100,504,22,NULL,NULL,'second topic','2026-12-10T10:30:00.123456Z'),
 (101,507,21,NULL,NULL,'other project','2026-12-10T10:30:00Z'),
 (200,501,24,NULL,NULL,'hidden discussion','2026-12-10T10:30:00Z');
 INSERT INTO mirror.comments(project_id,comment_id,user_id,parent_id,reply_to_user_id,content,created_at) VALUES
 (100,502,22,501,21,'reply','2026-12-10T10:35:00Z'),
 (100,503,21,501,999,'reply with unknown target','2026-12-10T10:35:00Z'),
 (100,505,21,501,24,'reply with hidden target','2026-12-10T10:35:00Z');`)
	var pngData bytes.Buffer
	if err := png.Encode(&pngData, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	image := pngData.Bytes()
	invalidImage := image[:16]
	imageDigest := fmt.Sprintf("%x", sha256.Sum256(image))
	invalidDigest := fmt.Sprintf("%x", sha256.Sum256(invalidImage))
	archiveHits := make(chan string, 10)
	archive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/internal/v1/repos/scratch-100/objects/"
		archiveHits <- r.URL.Path
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer web-test" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case prefix + imageDigest:
			_, _ = w.Write(image)
		case prefix + invalidDigest:
			_, _ = w.Write(invalidImage)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(archive.Close)
	setAvatar := func(userID int, kind, digest string, size int) {
		t.Helper()
		exec(`WITH avatar AS (
 INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES ($2,'sha256',$3,$3,$4,now(),now()) RETURNING blob_id
 ), object AS (
 INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id) SELECT 'scratch-100',$3,blob_id FROM avatar RETURNING blob_id
 ) UPDATE mirror.users SET avatar_blob_id = object.blob_id FROM object WHERE user_id = $1`, userID, kind, digest, size)
	}
	setAvatar(22, "repository", imageDigest, len(image))
	setAvatar(21, "avatar", invalidDigest, len(invalidImage))
	exec(`UPDATE mirror.users SET avatar_blob_id = (SELECT avatar_blob_id FROM mirror.users WHERE user_id = 22) WHERE user_id = 24;
 INSERT INTO mirror.repositories(repo_id) VALUES ('private');
 INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id)
 SELECT 'private',sha256,blob_id FROM mirror.repository_objects r JOIN mirror.users u ON u.avatar_blob_id = r.blob_id WHERE u.user_id = 22;`)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	reader, err := query.New(tx)
	if err != nil {
		t.Fatal(err)
	}
	ports := testPorts(reader, archiveapi.RepositoryClient{Client: archive.Client(), BaseURL: archive.URL, Token: "web-test"})
	ports.Discussion = reader
	h, err := NewHandler(ports, false)
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string, want int, out any) string {
		t.Helper()
		w := request(t, h, "GET", "/api/v1"+path)
		if w.Code != want || (out != nil && json.Unmarshal(w.Body.Bytes(), out) != nil) {
			t.Fatalf("GET %s: got %d %s, want %d", path, w.Code, w.Body.String(), want)
		}
		return w.Body.String()
	}

	var firstAuthors, lastAuthors api.ListAuthorsResponse
	exec(`INSERT INTO mirror.users(user_id,username) VALUES(26,'second');
 INSERT INTO mirror.projects(project_id,author_user_id,status_since,first_seen_at,last_observed_at) VALUES(600,26,now(),now(),now())`)
	body := get("/users?limit=1", 200, &firstAuthors)
	if len(firstAuthors.Items) != 1 || firstAuthors.Items[0].UserID != 22 || firstAuthors.Items[0].ProjectCount != 2 || firstAuthors.Items[0].AvatarPath == "" || firstAuthors.NextMarker == "" || strings.Contains(body, `"bio"`) {
		t.Fatalf("first authors: %s", body)
	}
	get("/users?marker="+firstAuthors.NextMarker, 200, &lastAuthors)
	if len(lastAuthors.Items) != 1 || lastAuthors.Items[0].UserID != 26 || lastAuthors.Items[0].ProjectCount != 1 || lastAuthors.NextMarker != "" {
		t.Fatalf("last authors: %+v", lastAuthors)
	}
	get("/users?limit=0", 400, nil)
	get("/users?marker=invalid", 400, nil)
	var author, commenter api.UserResponse
	get("/users/22", 200, &author)
	get("/users/21", 200, &commenter)
	if author.UserID != 22 || author.Username != "creator" || author.ProjectCount != 2 || author.Bio == nil || *author.Bio != "" || commenter.ProjectCount != 0 || commenter.Bio != nil {
		t.Fatalf("unexpected user profiles: %+v %+v", author, commenter)
	}
	var projects api.ListProjectsResponse
	const authorProjects = "/projects?authorId=22&status=active&limit=1"
	get(authorProjects, 200, &projects)
	if len(projects.Items) != 1 || projects.Items[0].ProjectID != 100 || projects.NextMarker == "" {
		t.Fatalf("unexpected author project page: %+v", projects)
	}
	item := projects.Items[0]
	var detail api.ProjectResponse
	detailBody := get("/projects/100", 200, &detail)
	if item.AuthorID == nil || *item.AuthorID != 22 || detail.AuthorID == nil || *detail.AuthorID != 22 ||
		author.AvatarPath != "/api/v1/users/22/avatar" || item.AuthorAvatarPath != author.AvatarPath || detail.AuthorAvatarPath != author.AvatarPath ||
		detail.AuthorUsername == nil || *detail.AuthorUsername != "saved-name" || strings.Contains(detailBody, `"bio"`) {
		t.Fatalf("unexpected author projection: %+v %s", item, detailBody)
	}
	var next, old, empty api.ListProjectsResponse
	get(authorProjects+"&marker="+projects.NextMarker, 200, &next)
	get("/projects?limit=1", 200, &old)
	get("/projects?authorId=21&status=active", 200, &empty)
	if len(next.Items) != 1 || next.Items[0].ProjectID != 101 || next.NextMarker != "" || empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("unexpected author project results: %+v %+v", next, empty)
	}
	get("/users?marker="+old.NextMarker, 400, nil)
	get(authorProjects+"&marker="+old.NextMarker, 400, nil)
	get("/projects?status=active&marker="+projects.NextMarker, 400, nil)
	get("/projects?authorId=21&status=active&marker="+projects.NextMarker, 400, nil)
	get("/projects?authorId=", 400, nil)
	for _, path := range []string{"/projects/300", "/projects/400", "/projects/500"} {
		body := get(path, 200, nil)
		if !strings.Contains(body, `"authorUsername"`) || strings.Contains(body, `"authorId"`) {
			t.Fatalf("unexpected legacy or hidden author response: %s", body)
		}
	}

	var roots, moreRoots, replies, moreReplies, lastReply, emptyComments api.ListCommentsResponse
	const comments = "/projects/100/comments"
	const thread = comments + "/501/replies"
	get(comments+"?limit=1", 200, &roots)
	if len(roots.Items) != 1 || roots.Items[0].CommentID != 504 || roots.Items[0].ReplyCount == nil || *roots.Items[0].ReplyCount != 0 ||
		!roots.Items[0].IsProjectAuthor || roots.CollectedCommentCount == nil || *roots.CollectedCommentCount != 5 || roots.NextMarker == "" {
		t.Fatalf("unexpected root page: %+v", roots)
	}
	get(comments+"?limit=1&marker="+roots.NextMarker, 200, &moreRoots)
	if len(moreRoots.Items) != 1 || moreRoots.Items[0].CommentID != 501 || moreRoots.Items[0].ReplyCount == nil || *moreRoots.Items[0].ReplyCount != 3 ||
		moreRoots.Items[0].Content != "<b>plain text</b>" || moreRoots.Items[0].IsProjectAuthor || moreRoots.CollectedCommentCount != nil || moreRoots.NextMarker != "" {
		t.Fatalf("unexpected last root page: %+v", moreRoots)
	}
	get(thread+"?limit=1", 200, &replies)
	if len(replies.Items) != 1 || replies.Items[0].CommentID != 502 || replies.Items[0].ReplyTo == nil || replies.Items[0].ReplyTo.UserID != 21 ||
		replies.Items[0].ParentID == nil || *replies.Items[0].ParentID != 501 || replies.Items[0].ReplyCount != nil || !replies.Items[0].IsProjectAuthor || replies.CollectedCommentCount != nil || replies.NextMarker == "" {
		t.Fatalf("unexpected replies page: %+v", replies)
	}
	get(thread+"?limit=1&marker="+replies.NextMarker, 200, &moreReplies)
	if len(moreReplies.Items) != 1 || moreReplies.Items[0].CommentID != 503 || moreReplies.Items[0].ReplyTo != nil || moreReplies.NextMarker == "" {
		t.Fatalf("unexpected second reply: %+v", moreReplies)
	}
	get(thread+"?marker="+moreReplies.NextMarker, 200, &lastReply)
	if len(lastReply.Items) != 1 || lastReply.Items[0].CommentID != 505 || lastReply.Items[0].ReplyTo != nil || lastReply.NextMarker != "" {
		t.Fatalf("unexpected last reply: %+v", lastReply)
	}
	get("/projects/300/comments", 200, &emptyComments)
	if emptyComments.Items == nil || len(emptyComments.Items) != 0 || emptyComments.Limit != 20 || emptyComments.CollectedCommentCount == nil || *emptyComments.CollectedCommentCount != 0 {
		t.Fatalf("unexpected empty discussion: %+v", emptyComments)
	}
	for _, path := range []string{comments + "?limit=201", comments + "?marker=!", thread + "?marker=" + roots.NextMarker,
		comments + "/504/replies?marker=" + replies.NextMarker, "/projects/101/comments?marker=" + roots.NextMarker, "/users/0"} {
		get(path, 400, nil)
	}
	for _, path := range []string{"/projects/200/comments", "/projects/400/comments", "/projects/999/comments", comments + "/502/replies", comments + "/507/replies",
		"/users/23", "/users/24", "/users/24/avatar", "/users/999/avatar"} {
		get(path, 404, nil)
	}
	if len(archiveHits) != 0 {
		t.Fatal("lookup accessed Archive before a visible avatar was requested")
	}
	checkImage := func() {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", author.AvatarPath, nil))
		if w.Code != 200 || w.Header().Get("Content-Type") != "image/png" || !bytes.Equal(w.Body.Bytes(), image) {
			t.Fatalf("unexpected avatar response: %d %v", w.Code, w.Header())
		}
	}
	checkImage()
	exec(`UPDATE mirror.blobs SET blob_kind = 'avatar' WHERE content_hash = $1`, imageDigest)
	checkImage()
	get("/users/21/avatar", 404, nil)
	exec(`UPDATE mirror.repository_objects SET sha256 = repeat('a',64) WHERE repo_id = 'scratch-100' AND sha256 = $1`, imageDigest)
	get("/users/22/avatar", 404, nil)
}
