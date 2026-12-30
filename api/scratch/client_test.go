package scratch

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientFetchesMetaProjectAndAsset(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/meta/84001":
			_, _ = w.Write([]byte(`{"id":84001,"public":true,"stats":{"loves":7}}`))
		case "/project/84001":
			if r.URL.Query().Get("token") != "project-token" {
				t.Fatalf("missing project token: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`{"targets":[]}`))
		case "/asset/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg/get/":
			_, _ = w.Write([]byte("asset bytes"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := NewClient(Config{MetadataURL: server.URL + "/meta", ProjectURL: server.URL + "/project", AssetURL: server.URL + "/asset", HTTP: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	meta, err := c.Meta(t.Context(), 84001)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(meta, &decoded) != nil || decoded.ID != 84001 {
		t.Fatalf("metadata = %s", meta)
	}
	project, err := c.ProjectJSON(t.Context(), 84001, "project-token")
	if err != nil || string(project) != `{"targets":[]}` {
		t.Fatalf("project = %s, %v", project, err)
	}
	asset, err := c.Asset(t.Context(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg")
	if err != nil || string(asset) != "asset bytes" {
		t.Fatalf("asset = %s, %v", asset, err)
	}
}

func TestClientRejectsInvalidAssetAndStatus(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	c, err := NewClient(Config{MetadataURL: server.URL, ProjectURL: server.URL, AssetURL: server.URL, HTTP: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Asset(t.Context(), "bad"); err == nil {
		t.Fatal("accepted invalid asset")
	}
	if _, err := c.Meta(t.Context(), 1); err == nil {
		t.Fatal("accepted Scratch HTTP 404")
	}
}
