package syncarchive_test

import (
	"database/sql"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	"github.com/goplus/rescratch/internal/archive/postgres/catalog"
	"github.com/goplus/rescratch/internal/gitserver/catalog/read"
	"github.com/goplus/rescratch/internal/gitserver/web"
)

func TestDatabaseConnectionRefused(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("postgres", "postgres://test@"+address+"/archive?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	reader, err := read.New(db)
	if err != nil {
		t.Fatal(err)
	}
	public, err := web.NewHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	private, err := archivehttp.NewHandler(catalog.New(db, nil), nil, "test", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		handler    http.Handler
		path, code string
	}{
		{public, "/api/v1/projects", "SERVICE_UNAVAILABLE"},
		{public, "/api/v1/projects/1", "SERVICE_UNAVAILABLE"},
		{private, archivehttp.CatalogPrefix + "1/sync-state", "STORAGE_UNAVAILABLE"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			tc.handler.ServeHTTP(w, req)
			var body struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != http.StatusServiceUnavailable || body.Code != tc.code {
				t.Fatalf("got %d %s, want 503 %s", w.Code, body.Code, tc.code)
			}
		})
	}
}
