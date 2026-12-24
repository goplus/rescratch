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
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

// A separate database lets the two service accounts and the legacy account authenticate independently.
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
	var canCreateDB, canCreateRole bool
	if err := admin.QueryRowContext(t.Context(), `SELECT rolsuper OR rolcreatedb, rolsuper OR rolcreaterole
FROM pg_roles WHERE rolname = current_user`).Scan(&canCreateDB, &canCreateRole); err != nil {
		t.Fatal("check test account privileges:", err)
	}
	if !canCreateDB || !canCreateRole {
		t.Skipf("service isolation requires CREATEDB and CREATEROLE; test account has CREATEDB=%t, CREATEROLE=%t", canCreateDB, canCreateRole)
	}
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	syncRole, gitRole := "sync_"+suffix, "git_"+suffix
	syncPassword, gitPassword := uuid.NewString(), uuid.NewString()
	webRole, webPassword := "web_"+suffix, uuid.NewString()
	legacyRole, legacyPassword := "legacy_"+suffix, uuid.NewString()
	for _, login := range []struct{ name, password string }{{syncRole, syncPassword}, {gitRole, gitPassword}, {webRole, webPassword}, {legacyRole, legacyPassword}} {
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
	legacyURL := dbURL
	legacyURL.User = url.UserPassword(legacyRole, legacyPassword)
	legacy := connect(t, &legacyURL)
	checkLegacy := func(t *testing.T) {
		t.Helper()
		for _, stmt := range []string{"SELECT * FROM mirror.collection_runs LIMIT 0", "SELECT project_id FROM mirror.request_attempts LIMIT 0"} {
			if _, err := legacy.ExecContext(t.Context(), stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		for _, stmt := range []string{"SELECT first_byte_ms FROM mirror.request_attempts LIMIT 0", "UPDATE mirror.request_attempts SET first_byte_ms=0 WHERE false"} {
			_, err := legacy.ExecContext(t.Context(), stmt)
			var denied *pq.Error
			if !errors.As(err, &denied) || denied.Code != "42501" {
				t.Fatalf("%s: expected permission denied, got %v", stmt, err)
			}
		}
	}
	for _, name := range paths {
		if name == "006_service_boundaries.sql" {
			if _, err := owner.ExecContext(t.Context(), `INSERT INTO mirror.collection_runs
				(run_id, config_path, config_sha256, configured_project_count, status, started_at, requested_rps, worker_count)
				VALUES (md5('pre-cutover')::uuid, 'old-worker', repeat('a', 64), 1, 'succeeded', now(), 1, 1)`); err != nil {
				t.Fatal(err)
			}
			role := pq.QuoteIdentifier(legacyRole)
			if _, err := owner.ExecContext(t.Context(), "GRANT USAGE ON SCHEMA mirror TO "+role+"; GRANT SELECT ON mirror.collection_runs TO "+role+"; GRANT SELECT(project_id) ON mirror.request_attempts TO "+role); err != nil {
				t.Fatal(err)
			}
			t.Run("legacy_before_upgrade", checkLegacy)
		}
		if _, err := owner.ExecContext(t.Context(), migrationSQL(t, name)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
		if name == "006_service_boundaries.sql" {
			t.Run("legacy_after_006", checkLegacy)
		}
	}
	t.Run("legacy_after_upgrade", func(t *testing.T) {
		for _, table := range []string{"collection_runs", "collection_run_results", "request_attempts", "sync_commit_plans", "pending_source_retries", "schedule_submissions"} {
			_, err := legacy.ExecContext(t.Context(), "SELECT 1 FROM sync."+table+" LIMIT 0")
			var denied *pq.Error
			if !errors.As(err, &denied) || denied.Code != "42501" {
				t.Fatalf("legacy access to %s: %v", table, err)
			}
		}
	})
	grants := strings.NewReplacer("rescratch_sync", syncRole, "rescratch_git", gitRole, "rescratch_web", webRole).Replace(migrationSQL(t, "../config/service-grants.sql"))
	if _, err := owner.ExecContext(t.Context(), grants); err != nil {
		t.Fatal(err)
	}

	t.Run("web raw comments", func(t *testing.T) {
		tx, err := owner.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec("GRANT SELECT ON mirror.comments TO " + pq.QuoteIdentifier(webRole)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(t.Context(), grants); err == nil || !strings.Contains(err.Error(), "unexpected access for "+webRole+" on mirror.comments") {
			t.Fatalf("expected raw comment grant rejection, got %v", err)
		}
	})
	t.Run("web sync column access", func(t *testing.T) {
		tx, err := owner.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec("GRANT SELECT(run_id) ON sync.collection_runs TO " + pq.QuoteIdentifier(webRole)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(t.Context(), grants); err == nil || !strings.Contains(err.Error(), "unexpected access for "+webRole+" on sync.collection_runs") {
			t.Fatalf("expected web grant audit to reject sync column access, got %v", err)
		}
	})
	t.Run("web", func(t *testing.T) {
		u := dbURL
		u.User = url.UserPassword(webRole, webPassword)
		db := connect(t, &u)
		if _, err := db.ExecContext(t.Context(), "SELECT 1 FROM mirror.projects, mirror.root_comments WHERE false"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), "SELECT project_id, receipt_json, published_at, observation_id, source_run_id FROM mirror.catalog_publication_operations WHERE false"); err != nil {
			t.Fatal(err)
		}
		for _, stmt := range []string{
			"UPDATE mirror.projects SET project_id=project_id WHERE false",
			"SELECT 1 FROM sync.collection_runs WHERE false",
			"SELECT request_sha256 FROM mirror.catalog_publication_operations WHERE false",
			"UPDATE mirror.catalog_publication_operations SET receipt_json='{}' WHERE false",
		} {
			_, err := db.ExecContext(t.Context(), stmt)
			var denied *pq.Error
			if !errors.As(err, &denied) || denied.Code != "42501" {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
	})
	// Select one writable column from every physical table and compatibility view.
	rows, err := owner.QueryContext(t.Context(), `SELECT n.nspname, c.relname, c.relkind = 'v', a.attname
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL (SELECT attname FROM pg_attribute
    WHERE attrelid=c.oid AND attnum>0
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
		{syncRole, syncPassword, "sync", 6, 19}, {gitRole, gitPassword, "mirror", 19, 6},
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
					canExecute := allowed
					if r.name == "users" || r.name == "comments" || r.name == "comment_page_receipts" {
						canExecute = allowed && !strings.HasPrefix(stmt, "DELETE") && !(r.name != "users" && strings.HasPrefix(stmt, "UPDATE"))
					}
					if canExecute && err != nil || !canExecute && (!errors.As(err, &denied) || denied.Code != "42501") {
						t.Fatalf("%s: %v", stmt, err)
					}
				}
			}
			if own != tc.own || foreign != tc.foreign || views != 1 {
				t.Fatalf("checked %d own, %d foreign, %d views", own, foreign, views)
			}
			ids, err := os.ReadFile("../testdata/project-ids.txt")
			if err != nil {
				t.Fatal(err)
			}
			projects := strings.Fields(string(ids))
			if len(projects) != 54 {
				t.Fatalf("expected 54 sample projects, got %d", len(projects))
			}
			for _, id := range projects {
				var stored string
				if tc.schema == "sync" {
					err = db.QueryRow("INSERT INTO sync.collection_run_results(run_id,project_id,status) VALUES (md5('pre-cutover')::uuid,$1,'pending') RETURNING project_id", id).Scan(&stored)
				} else {
					err = db.QueryRow("INSERT INTO mirror.repositories(repo_id) VALUES ($1) RETURNING repo_id", "scratch-"+id).Scan(&stored)
					stored = strings.TrimPrefix(stored, "scratch-")
				}
				if err != nil || stored != id {
					t.Fatalf("sample project %s: got %q, error %v", id, stored, err)
				}
			}
			t.Logf("54 sample projects; %d owned tables, %d foreign tables and %d restricted views", own, foreign, views)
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

	t.Run("retire_legacy_role", func(t *testing.T) {
		if err := legacy.Close(); err != nil {
			t.Fatal(err)
		}
		role := pq.QuoteIdentifier(legacyRole)
		if _, err := owner.ExecContext(t.Context(), "ALTER ROLE "+role+" NOLOGIN;"+
			"REVOKE ALL ON SCHEMA mirror, sync FROM "+role+";"+
			"REVOKE ALL ON ALL TABLES IN SCHEMA mirror, sync FROM "+role+";"+
			"REVOKE ALL ON ALL SEQUENCES IN SCHEMA mirror, sync FROM "+role); err != nil {
			t.Fatal(err)
		}
		var oldLogin, oldTable, oldColumn bool
		if err := owner.QueryRowContext(t.Context(), `SELECT rolcanlogin,
			has_table_privilege(oid, 'sync.collection_runs', 'SELECT'),
			has_column_privilege(oid, 'sync.request_attempts', 'project_id', 'SELECT')
			FROM pg_roles WHERE rolname=$1`, legacyRole).Scan(&oldLogin, &oldTable, &oldColumn); err != nil || oldLogin || oldTable || oldColumn {
			t.Fatalf("legacy login=%t, table=%t, column=%t: %v", oldLogin, oldTable, oldColumn, err)
		}
		var views int
		if err := owner.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_views WHERE schemaname='mirror' AND viewname<>'root_comments'").Scan(&views); err != nil || views != 0 {
			t.Fatalf("compatibility views=%d: %v", views, err)
		}
		var status string
		if err := owner.QueryRowContext(t.Context(), `SELECT status FROM sync.collection_runs
			WHERE run_id=md5('pre-cutover')::uuid AND config_path='old-worker'`).Scan(&status); err != nil || status != "succeeded" {
			t.Fatalf("old run after cleanup: %q, %v", status, err)
		}
	})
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

func TestRootCommentsPreserveLegacyReplies(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "024_users_comments.sql")
	_, err := db.Exec(`ALTER TABLE mirror.comments ADD COLUMN parent_id bigint;
 INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES(100,now(),now(),now());
 INSERT INTO mirror.users(user_id,username) VALUES(21,'reader');
 INSERT INTO mirror.comments(project_id,comment_id,user_id,parent_id,content,created_at) VALUES(100,1,21,NULL,'root',now()),(100,2,21,1,'reply',now());` + migrationSQL(t, "025_root_comments.sql"))
	if err != nil {
		t.Fatal(err)
	}
	var total, id int
	err = db.QueryRow(`SELECT (SELECT count(*) FROM mirror.comments),(SELECT comment_id FROM mirror.root_comments)`).Scan(&total, &id)
	if err != nil || total != 2 || id != 1 {
		t.Fatalf("total=%d root=%d err=%v", total, id, err)
	}
}
