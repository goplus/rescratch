package main

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
)

func TestDatabaseURL(t *testing.T) {
	db := config.Default().Database
	db.Host = "::1"
	db.Name = "test db"
	db.User = "user@name"
	db.SSLMode = "verify-full"
	db.SSLRootCert = "/certs/root cert.pem"
	db.ConnectTimeout = 750 * time.Millisecond
	password := "special:@/?#% password"
	u, err := url.Parse(databaseURL(db, password))
	if err != nil {
		t.Fatal(err)
	}
	actual, _ := u.User.Password()
	if actual != password || u.User.Username() != db.User || u.Host != "[::1]:5432" || u.Path != "/test db" {
		t.Fatal("credentials or database address were not escaped correctly")
	}
	if u.Query().Get("connect_timeout") != "1" || u.Query().Get("sslmode") != "verify-full" || u.Query().Get("sslrootcert") != db.SSLRootCert || !strings.Contains(u.Query().Get("options"), "default_transaction_read_only=on") {
		t.Fatal("TLS, timeout or read-only settings missing")
	}
}

func TestOpenReaderModes(t *testing.T) {
	reader, closeReader, err := openReader(context.Background(), "not-used.yaml", "../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	defer closeReader()
	if err := reader.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openReader(context.Background(), "not-found.yaml", ""); err == nil {
		t.Fatal("missing database configuration must fail, not fall back to fixtures")
	}
}
