package archive

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRepositoryClientServiceURL(t *testing.T) {
	for _, address := range []string{"https://archive.internal", "http://archive.internal", "http://10.0.0.10:8092", "http://[::1]:8092"} {
		t.Run(address, func(t *testing.T) {
			calls := 0
			client := RepositoryClient{BaseURL: address, Token: "test-token", Client: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.String() != address+"/internal/v1/repos/test" || r.Header.Get("Authorization") != "Bearer test-token" {
					t.Fatalf("unexpected authenticated request: %s", r.URL)
				}
				return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})}}
			if err := client.EnsureRepo(t.Context(), "test"); err != nil || calls != 1 {
				t.Fatalf("calls=%d: %v", calls, err)
			}
		})
	}
	for _, address := range []string{"ftp://archive.internal", "http://", "http://user:secret@archive.internal", "http://archive.internal?token=secret", "https://archive.internal#fragment"} {
		t.Run(address, func(t *testing.T) {
			client := RepositoryClient{BaseURL: address, Token: "test-token", Client: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
				t.Fatal("invalid URL reached transport")
				return nil, nil
			})}}
			if err := client.EnsureRepo(t.Context(), "test"); err == nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("invalid URL: %v", err)
			}
		})
	}
}

func TestRepositoryClientDoesNotRedirect(t *testing.T) {
	for _, protocol := range []string{"http", "https"} {
		t.Run(protocol, func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("followed redirect with service credentials") }))
			defer target.Close()
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			}))
			if protocol == "https" {
				server.StartTLS()
			} else {
				server.Start()
			}
			defer server.Close()
			client := RepositoryClient{BaseURL: server.URL, Token: "test-token", Client: server.Client()}
			if err := client.EnsureRepo(t.Context(), "test"); err == nil {
				t.Fatal("accepted redirected request")
			}
		})
	}
}
