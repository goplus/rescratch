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
 INSERT INTO mirror.users(user_id,username) VALUES (21,'reader'),(22,'creator'),(23,'unlinked'),(24,'hidden');
 INSERT INTO mirror.comments(project_id,comment_id,user_id,content,created_at) VALUES
 (100,501,21,'<b>plain text</b>','2026-12-10T10:30:00.123456Z'),
 (100,504,22,'second topic','2026-12-10T10:30:00.123456Z'),
 (101,507,21,'other project','2026-12-10T10:30:00Z'),
 (200,501,24,'hidden discussion','2026-12-10T10:30:00Z');`)
	// 006 之前的采样只在 project_metric_history 中保存指标。
	exec(`WITH samples AS (
 INSERT INTO mirror.observations(project_id,result,observed_at,metrics)
 SELECT 100,'error',(((now() AT TIME ZONE 'Asia/Shanghai')::date - n)+time '08:00') AT TIME ZONE 'Asia/Shanghai', CASE WHEN n=2 THEN '{"loves":12,"favorites":0}'::jsonb END
 FROM (VALUES (3),(2),(1)) d(n) RETURNING observation_id,observed_at)
 INSERT INTO mirror.project_metric_history(project_id,valid_from,source_observation_id,loves,favorites,comments)
 SELECT 100,observed_at,observation_id,12,0,5 FROM samples ORDER BY observed_at LIMIT 1;
 INSERT INTO mirror.observations(project_id,result,observed_at,metrics)
 SELECT 100,'error',(((now() AT TIME ZONE 'Asia/Shanghai')::date - n)+time '15:00') AT TIME ZONE 'Asia/Shanghai',payload
 FROM (VALUES (2,'{"loves":23,"favorites":0}'::jsonb),(1,'{"loves":null,"comments":99}'::jsonb)) d(n,payload)`)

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
		if strings.HasSuffix(r.URL.Path, "/metadata") {
			w.WriteHeader(404)
			fmt.Fprint(w, `{"code":"OBJECT_NOT_FOUND"}`)
			return
		}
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
	exec(`INSERT INTO archive.projects(project_id,author) SELECT project_id,author_username FROM mirror.projects`)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	reader, err := query.New(tx)
	if err != nil {
		t.Fatal(err)
	}
	reader.Client = archiveapi.WorkClient{RepositoryClient: archiveapi.RepositoryClient{Client: archive.Client(), BaseURL: archive.URL, Token: "web-test"}}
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
	authorBody := get("/users/22", 200, &author)
	get("/users/21", 200, &commenter)
	if author.UserID != 22 || author.Username != "creator" || author.ProjectCount != 2 || strings.Contains(authorBody, `"bio"`) || commenter.ProjectCount != 0 {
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

	var roots, moreRoots, emptyComments api.ListCommentsResponse
	const comments = "/projects/100/comments"
	const thread = comments + "/501/replies"
	get(comments+"?limit=1", 200, &roots)
	if len(roots.Items) != 1 || roots.Items[0].CommentID != 504 ||
		roots.Items[0].Author.AvatarPath != author.AvatarPath || !roots.Items[0].IsProjectAuthor || roots.CollectedCommentCount == nil || *roots.CollectedCommentCount != 2 || roots.NextMarker == "" {
		t.Fatalf("unexpected root page: %+v", roots)
	}
	get(comments+"?limit=1&marker="+roots.NextMarker, 200, &moreRoots)
	if len(moreRoots.Items) != 1 || moreRoots.Items[0].CommentID != 501 ||
		moreRoots.Items[0].Content != "<b>plain text</b>" || moreRoots.Items[0].IsProjectAuthor || moreRoots.CollectedCommentCount != nil || moreRoots.NextMarker != "" {
		t.Fatalf("unexpected last root page: %+v", moreRoots)
	}
	exec(`UPDATE mirror.blobs SET verification_status='pending' WHERE content_hash=$1`, invalidDigest)
	var unverified api.ListCommentsResponse
	get(comments+"?limit=1&marker="+roots.NextMarker, 200, &unverified)
	if len(unverified.Items) != 1 || unverified.Items[0].Author.AvatarPath != "" {
		t.Fatalf("unverified commenter avatar: %+v", unverified)
	}
	exec(`UPDATE mirror.blobs SET verification_status='verified' WHERE content_hash=$1`, invalidDigest)
	get(thread, 404, nil)
	for _, days := range []int{7, 30, 90} {
		var trend api.TrendsResponse
		path := "/projects/100/trends"
		if days != 7 {
			path += fmt.Sprintf("?days=%d", days)
		}
		raw := get(path, 200, &trend)
		if trend.Days != days || trend.TimeZone != "Asia/Shanghai" || len(trend.Points) != days || strings.Contains(raw, "comments") {
			t.Fatal(raw)
		}
		for i, p := range trend.Points[days-4 : days-2] {
			if p.SampledAt == nil || p.Date != p.SampledAt.Format("2006-01-02") || p.Loves == nil || *p.Loves != []int64{12, 23}[i] || p.Favorites == nil || *p.Favorites != 0 || p.Views != nil {
				t.Fatalf("sample: %+v", p)
			}
		}
		if trend.Points[days-3].SampledAt.Hour() != 15 {
			t.Fatal("expected last daily observation")
		}
		if p := trend.Points[days-2]; p.SampledAt != nil || p.Loves != nil || p.Favorites != nil {
			t.Fatalf("filled gap: %+v", p)
		}
	}
	get("/projects/100/trends?days=8", 400, nil)
	get("/projects/200/trends", 404, nil)
	get("/projects/999/trends", 404, nil)
	get("/projects/300/comments", 200, &emptyComments)
	if emptyComments.Items == nil || len(emptyComments.Items) != 0 || emptyComments.Limit != 20 || emptyComments.CollectedCommentCount == nil || *emptyComments.CollectedCommentCount != 0 {
		t.Fatalf("unexpected empty discussion: %+v", emptyComments)
	}
	for _, path := range []string{comments + "?limit=201", comments + "?marker=!", "/projects/101/comments?marker=" + roots.NextMarker, "/users/0"} {
		get(path, 400, nil)
	}
	for _, path := range []string{"/projects/200/comments", "/projects/400/comments", "/projects/999/comments", comments + "/502/replies", comments + "/507/replies",
		"/users/23", "/users/24", "/users/24/avatar", "/users/999/avatar"} {
		get(path, 404, nil)
	}
	if len(archiveHits) != 0 {
		t.Fatal("lookup accessed Archive before a visible avatar was requested")
	}
	content, err := NewContentHandler(ports, false)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	content.ServeHTTP(w, httptest.NewRequest("GET", author.AvatarPath, nil))
	if w.Code != 404 {
		t.Fatalf("content avatar status = %d", w.Code)
	}
	etag := `"` + imageDigest + `"`
	checkImage := func() {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", author.AvatarPath, nil))
		if w.Code != 200 || w.Header().Get("ETag") != etag || w.Header().Get("Content-Type") != "image/png" || !bytes.Equal(w.Body.Bytes(), image) {
			t.Fatalf("unexpected avatar response: %d %v", w.Code, w.Header())
		}
	}
	checkImage()
	hits := len(archiveHits)
	req := httptest.NewRequest("GET", author.AvatarPath, nil)
	req.Header.Set("If-None-Match", etag)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 304 || w.Body.Len() != 0 || w.Header().Get("ETag") != etag || len(archiveHits) != hits {
		t.Fatalf("conditional avatar status=%d archive hits=%d", w.Code, len(archiveHits))
	}
	exec(`UPDATE mirror.blobs SET blob_kind = 'avatar' WHERE content_hash = $1`, imageDigest)
	checkImage()
	get("/users/21/avatar", 404, nil)
	exec(`UPDATE mirror.repository_objects SET sha256 = repeat('a',64) WHERE repo_id = 'scratch-100' AND sha256 = $1`, imageDigest)
	get("/users/22/avatar", 404, nil)
}
