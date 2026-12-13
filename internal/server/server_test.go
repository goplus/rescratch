package server

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestWarnInsecureHTTP(t *testing.T) {
	for _, tc := range []struct {
		name     string
		raw      string
		wantHost string
	}{
		{"remote HTTP", "http://archive.example:8090", "archive.example:8090"},
		{"redacts endpoint secrets", "http://private-user:private-password@archive.example:8090/private-path?token=private-query#private-fragment", "archive.example:8090"},
		{"remote IPv6", "http://[2001:db8::1]:8090", "[2001:db8::1]:8090"},
		{"HTTPS", "https://archive.example:8090", ""},
		{"localhost", "http://localhost:8090", ""},
		{"uppercase localhost", "http://LOCALHOST:8090", ""},
		{"IPv4 loopback", "http://127.0.0.1:8090", ""},
		{"IPv6 loopback", "http://[::1]:8090", ""},
		{"invalid URL", "http://archive.example:%zz", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			WarnInsecureHTTP("archive", tc.raw)

			got := output.String()
			if tc.wantHost == "" {
				if got != "" {
					t.Fatalf("unexpected warning: %s", got)
				}
				return
			}
			for _, want := range []string{"level=WARN", "service=archive", "http", tc.wantHost} {
				if !strings.Contains(got, want) {
					t.Errorf("warning missing %q: %s", want, got)
				}
			}
			var leaked []string
			for _, secret := range []string{"private-user", "private-password", "private-path", "private-query", "private-fragment"} {
				if strings.Contains(got, secret) {
					leaked = append(leaked, secret)
				}
			}
			if len(leaked) != 0 {
				t.Errorf("warning exposed URL secrets %q: %s", leaked, got)
			}
		})
	}
}
