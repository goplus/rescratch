package web

import (
	"net/http"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestPostgreSQLDiscussionDisabled(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	if _, err := db.Exec(`INSERT INTO archive.projects(project_id,author_id,last_observed_at) VALUES(1,2,now()),(2,NULL,NULL);
 INSERT INTO archive.projects(project_id,status,last_observed_at) VALUES(3,NULL,now())`); err != nil {
		t.Fatal(err)
	}
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	ports := testPorts(reader, archiveapi.RepositoryClient{})
	ports.Avatars = reader
	handler, err := NewHandler(ports, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/users", "/users/2", "/projects/1/comments", "/projects/1/trends"} {
		assertError(t, request(t, handler, http.MethodGet, "/api/v1"+path), 404, "ROUTE_NOT_FOUND")
	}
	for _, path := range []string{"/projects/2", "/projects/3", "/users/2/avatar", "/projects/1/thumbnail"} {
		if w := request(t, handler, http.MethodGet, "/api/v1"+path); w.Code != 404 {
			t.Fatal(path, w.Code, w.Body)
		}
	}
	if w := request(t, handler, http.MethodGet, "/api/v1/projects/1"); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
}
