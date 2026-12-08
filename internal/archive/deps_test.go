package archive

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// A trailing slash forbids the package and its descendants.
var kernelImportRules = []string{"database/sql/", "net/http/", "github.com/lib/pq/"}

func forbiddenImport(pkg string, rules []string) bool {
	for _, path := range rules {
		if pkg == strings.TrimSuffix(path, "/") || strings.HasSuffix(path, "/") && strings.HasPrefix(pkg, path) {
			return true
		}
	}
	return false
}

func TestKernelImportRules(t *testing.T) {
	for root, subpackage := range map[string]string{
		"database/sql":      "database/sql/driver",
		"net/http":          "net/http/httptest",
		"github.com/lib/pq": "github.com/lib/pq/oid",
	} {
		for _, pkg := range []string{root, subpackage} {
			if !forbiddenImport(pkg, kernelImportRules) {
				t.Errorf("kernel allows %s", pkg)
			}
		}
		if forbiddenImport(root+"test", kernelImportRules) {
			t.Errorf("kernel forbids sibling %stest", root)
		}
	}
}

func TestArchiveImports(t *testing.T) {
	for _, tc := range []struct {
		pattern   string
		forbidden []string
	}{
		{"./internal/archive", kernelImportRules},
		{"./cmd/rescratch-web", []string{"github.com/goplus/rescratch/internal/archive/"}},
		{"./internal/web/...", []string{"github.com/goplus/rescratch/internal/archive/"}},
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
				// The publication UUID implements driver.Valuer. Only its transitive
				// dependency on the standard driver interfaces is allowed.
				if tc.pattern == "./internal/archive" && pkg == "database/sql/driver" {
					direct := exec.Command("go", "list", "-f", "{{range .Imports}}{{.}} {{end}}", tc.pattern)
					direct.Dir = cmd.Dir
					imports, err := direct.CombinedOutput()
					if err != nil {
						t.Fatalf("go list direct imports: %v: %s", err, imports)
					}
					if !slices.Contains(strings.Fields(string(imports)), pkg) {
						continue
					}
				}
				if forbiddenImport(pkg, tc.forbidden) {
					t.Errorf("%s imports %s", tc.pattern, pkg)
				}
			}
		})
	}
}
