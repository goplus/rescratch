// Package postgres opens the database pools used by the archive and Web processes.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/lib/pq"
)

func Open(cfg config.Database, readOnly bool) (*sql.DB, error) {
	password, err := cfg.Password()
	if err != nil {
		return nil, err
	}
	// 先校验连接参数；驱动的 URL 解析错误可能含密码，去掉 URL 后再返回原因。
	connector, err := pq.NewConnector(databaseURL(cfg, password, readOnly))
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, fmt.Errorf("database initialization failed: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ConnectTimeout)
	defer cancel()
	if readOnly {
		err = checkReadOnly(ctx, db)
	} else {
		err = db.PingContext(ctx)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("database startup check: %w", err)
	}
	return db, nil
}

func databaseURL(cfg config.Database, password string, readOnly bool) string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.Name,
	}
	params := url.Values{
		"sslmode":         {cfg.SSLMode},
		"connect_timeout": {strconv.FormatInt(int64((cfg.ConnectTimeout+time.Second-1)/time.Second), 10)},
		"options":         {"-c timezone=UTC"},
	}
	if readOnly {
		params.Set("options", "-c default_transaction_read_only=on -c timezone=UTC")
	}
	if cfg.SSLRootCert != "" {
		params.Set("sslrootcert", cfg.SSLRootCert)
	}
	u.RawQuery = params.Encode()
	return u.String()
}

// Probe the login's actual grants in a rollback-only, explicitly read-write
// transaction. A read-only session default alone would also mask a writer login.
func checkReadOnly(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET TRANSACTION READ WRITE"); err == nil {
		_, err = tx.ExecContext(ctx, "UPDATE archive.projects SET project_id = project_id WHERE false")
	}
	if err == nil {
		return errors.New("web requires a read-only database user: write probe succeeded")
	}
	var pg *pq.Error
	if !errors.As(err, &pg) {
		return err
	}
	// Check grants even on a read-only replica, where the write probe returns 25006.
	if pg.Code != "42501" && pg.Code != "25006" {
		return err
	}
	if err = tx.Rollback(); err != nil {
		return err
	}
	// The probe covers projects. Also reject partial write grants on other application tables.
	var writable, syncReadable bool
	err = db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname IN ('archive','mirror','sync') AND c.relkind IN ('r','p','v')
  AND (has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE') OR has_any_column_privilege(c.oid, 'INSERT,UPDATE'))),
 EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'sync' AND c.relkind IN ('r','p','v','m','f') AND has_any_column_privilege(c.oid, 'SELECT'))`).Scan(&writable, &syncReadable)
	if err == nil && writable {
		return errors.New("web requires a read-only database user: role has application table write privileges")
	}
	if err == nil && syncReadable {
		return errors.New("web database user has read access to sync tables")
	}
	return err
}
