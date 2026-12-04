package migrations

import (
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// A separate database lets both ordinary LOGIN roles authenticate across separate connections.
func TestServiceRoleIsolation(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL cluster")
	}
	adminURL, err := url.Parse(dsn)
	if err != nil || (adminURL.Scheme != "postgres" && adminURL.Scheme != "postgresql") {
		t.Fatal("TEST_DATABASE_URL must be a PostgreSQL URL")
	}
	admin := connect(t, adminURL)
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	syncRole, gitRole := "sync_"+suffix, "git_"+suffix
	syncPassword, gitPassword := uuid.NewString(), uuid.NewString()
	for _, login := range []struct{ name, password string }{{syncRole, syncPassword}, {gitRole, gitPassword}} {
		name := pq.QuoteIdentifier(login.name)
		if _, err := admin.ExecContext(t.Context(), "CREATE ROLE "+name+" LOGIN PASSWORD "+pq.QuoteLiteral(login.password)); err != nil {
			t.Fatal("create test login:", err)
		}
		t.Cleanup(func() {
			if _, err := admin.Exec("DROP ROLE " + name); err != nil {
				t.Error(err)
			}
		})
	}
	database := "rescratch_roles_" + suffix
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE " + database); err != nil {
			t.Error(err)
		}
	})
	dbURL := *adminURL
	dbURL.Path = "/" + database
	q := dbURL.Query()
	q.Del("dbname")
	dbURL.RawQuery = q.Encode()
	owner := connect(t, &dbURL)
	paths, err := filepath.Glob("*.sql")
	if err != nil || len(paths) == 0 {
		t.Fatal("find migration files:", err)
	}
	for _, name := range paths {
		if _, err := owner.ExecContext(t.Context(), migrationSQL(t, name)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	grants := strings.NewReplacer("rescratch_sync", syncRole, "rescratch_git", gitRole).Replace(migrationSQL(t, "../config/service-grants.sql"))
	if _, err := owner.ExecContext(t.Context(), grants); err != nil {
		t.Fatal(err)
	}

	// Select one writable column from every physical table and compatibility view.
	rows, err := owner.QueryContext(t.Context(), `SELECT n.nspname, c.relname, c.relkind = 'v', a.attname
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL (SELECT attname FROM pg_attribute
    WHERE attrelid=CASE WHEN c.relkind='v' THEN to_regclass(format('sync.%I',c.relname)) ELSE c.oid END AND attnum>0
    AND NOT attisdropped AND attidentity='' AND attgenerated='' ORDER BY attnum LIMIT 1) a
WHERE n.nspname IN ('sync','mirror') AND c.relkind IN ('r','v') ORDER BY 1,2`)
	if err != nil {
		t.Fatal(err)
	}
	type relation struct {
		schema, name string
		view         bool
		column       string
	}
	var relations []relation
	for rows.Next() {
		var r relation
		if err := rows.Scan(&r.schema, &r.name, &r.view, &r.column); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		relations = append(relations, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	var cross int
	if err := owner.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_constraint k
JOIN pg_class a ON a.oid=k.conrelid JOIN pg_class b ON b.oid=k.confrelid
WHERE k.contype='f' AND a.relnamespace IN ('mirror'::regnamespace,'sync'::regnamespace)
 AND (a.relnamespace<>b.relnamespace OR NOT k.convalidated)`).Scan(&cross); err != nil || cross != 0 {
		t.Fatalf("invalid or cross-service foreign keys: %d, %v", cross, err)
	}

	for _, tc := range []struct {
		role, password, schema string
		own, foreign           int
	}{
		{syncRole, syncPassword, "sync", 6, 15}, {gitRole, gitPassword, "mirror", 15, 6},
	} {
		t.Run(tc.schema, func(t *testing.T) {
			loginURL := dbURL
			loginURL.User = url.UserPassword(tc.role, tc.password)
			db := connect(t, &loginURL)
			var session, current string
			if err := db.QueryRow("SELECT session_user,current_user").Scan(&session, &current); err != nil || session != tc.role || current != tc.role {
				t.Fatalf("authenticated as %q/%q: %v", session, current, err)
			}
			var own, foreign, views int
			for _, r := range relations {
				table := pq.QuoteIdentifier(r.schema) + "." + pq.QuoteIdentifier(r.name)
				col := pq.QuoteIdentifier(r.column)
				allowed := r.schema == tc.schema && !r.view
				switch {
				case r.view:
					views++
				case allowed:
					own++
				default:
					foreign++
				}
				// Zero-row writes exercise all four permissions without supplying business records.
				for _, stmt := range []string{"SELECT 1 FROM " + table + " WHERE false",
					"INSERT INTO " + table + " (" + col + ") SELECT NULL WHERE false",
					"UPDATE " + table + " SET " + col + "=DEFAULT WHERE false", "DELETE FROM " + table + " WHERE false"} {
					_, err := db.ExecContext(t.Context(), stmt)
					var denied *pq.Error
					if allowed && err != nil || !allowed && (!errors.As(err, &denied) || denied.Code != "42501") {
						t.Fatalf("%s: %v", stmt, err)
					}
				}
			}
			if own != tc.own || foreign != tc.foreign || views != 6 {
				t.Fatalf("checked %d own, %d foreign, %d views", own, foreign, views)
			}
			var insert, read, update, remove string
			if tc.schema == "sync" {
				insert = "INSERT INTO sync.crawl_state(project_id) VALUES (501)"
				read = "SELECT count(*) FROM sync.crawl_state WHERE project_id=501"
				update = "UPDATE sync.crawl_state SET fail_count=1 WHERE project_id=501"
				remove = "DELETE FROM sync.crawl_state WHERE project_id=501"
			} else {
				insert = "INSERT INTO mirror.repositories(repo_id) VALUES ('fixture')"
				read = "SELECT count(*) FROM mirror.repositories WHERE repo_id='fixture'"
				update = "UPDATE mirror.repositories SET repo_id='renamed' WHERE repo_id='fixture'"
				remove = "DELETE FROM mirror.repositories WHERE repo_id='renamed'"
			}
			writeOne(t, db, insert)
			var count int
			if err := db.QueryRowContext(t.Context(), read).Scan(&count); err != nil || count != 1 {
				t.Fatalf("read own row: count=%d, error=%v", count, err)
			}
			writeOne(t, db, update)
			writeOne(t, db, remove)
			t.Logf("read/write on %d owned tables; 42501 on %d foreign tables and %d legacy views; inserted, read, updated and deleted a row", own, foreign, views)
		})
	}

	// Deployment must also catch inherited or column-only grants left by an older installation.
	if _, err := owner.ExecContext(t.Context(), "GRANT SELECT (project_id) ON mirror.projects TO "+pq.QuoteIdentifier(syncRole)); err != nil {
		t.Fatal(err)
	}
	_, err = owner.ExecContext(t.Context(), grants)
	var unexpected *pq.Error
	if !errors.As(err, &unexpected) || unexpected.Code != "P0001" {
		t.Fatalf("grant check accepted foreign column access: %v", err)
	}
}

func connect(t *testing.T, u *url.URL) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal("invalid test database connection")
	}
	t.Cleanup(func() { db.Close() })
	if err := db.PingContext(t.Context()); err != nil {
		t.Fatal("connect to test database:", err)
	}
	return db
}

func writeOne(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	result, err := db.ExecContext(t.Context(), statement)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("expected one affected row, got %d: %v", count, err)
	}
}
