package archive

import (
	"os/exec"
	"strings"
	"testing"
)

func TestArchiveImports(t *testing.T) {
	for _, tc := range []struct {
		pattern   string
		forbidden []string
	}{
		{"./internal/archive", []string{"database/sql", "net/http", "github.com/lib/pq"}},
		{"./api/archive", []string{"github.com/goplus/rescratch/"}},
		{"./api/...", []string{"github.com/goplus/rescratch/internal/", "database/sql"}},
		{"./internal/archive/blob", []string{"database/sql"}},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			cmd := exec.Command("go", "list", "-deps", "-f", "{{if .DepOnly}}{{.ImportPath}}{{end}}", tc.pattern)
			cmd.Dir = "../.."
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("go list: %v: %s", err, output)
			}
			for line := range strings.Lines(string(output)) {
				pkg := strings.TrimSpace(line)
				for _, path := range tc.forbidden {
					if pkg == path || strings.HasSuffix(path, "/") && strings.HasPrefix(pkg, path) {
						t.Errorf("%s imports %s", tc.pattern, pkg)
					}
				}
			}
		})
	}
}
