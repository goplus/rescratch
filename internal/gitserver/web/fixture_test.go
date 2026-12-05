package webserver

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestFixtureValidation(t *testing.T) {
	for name, data := range map[string]string{
		"null":       "null",
		"bad JSON":   "{",
		"unknown":    `[{"project":{"projectId":1,"status":"active","project_token":"secret"}}]`,
		"duplicate":  `[{"project":{"projectId":1,"status":"active"}},{"project":{"projectId":1,"status":"active"}}]`,
		"invalid ID": `[{"project":{"projectId":0,"status":"active"}}]`,
		"bad status": `[{"project":{"projectId":1,"status":"partial"}}]`,
		"bad count":  `[{"project":{"projectId":1,"status":"active"},"versionCount":-1}]`,
		"extra JSON": "[] {}",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fixture.json")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadFixture(path); err == nil {
				t.Fatal("invalid fixture was accepted")
			}
		})
	}
	if _, err := LoadFixture(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing fixture was accepted")
	}
	reader, err := LoadFixture("../../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reader.ListProjects(ctx, ProjectFilter{Limit: 1}); err == nil {
		t.Fatal("cancelled fixture request was accepted")
	}
	if _, err := reader.GetProject(ctx, 100); err == nil {
		t.Fatal("cancelled fixture detail request was accepted")
	}
}
