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

const module = "github.com/goplus/rescratch/"

func goList(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command("go", append([]string{"list"}, args...)...)
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v: %s", err, out)
	}
	return string(out)
}

func TestArchiveImports(t *testing.T) {
	for _, tc := range []struct {
		pattern   string
		forbidden []string
	}{
		{"./internal/archive", kernelImportRules},
		// The scheduler API package also contains its HTTP client. Keep the
		// scheduler core isolated from SQL and executor/archive internals while
		// allowing that client dependency to flow through the public API package.
		{"./internal/scheduler", append([]string{"database/sql/", "github.com/lib/pq/"}, module+"internal/executor/", module+"internal/archive/", module+"internal/scheduler/postgres/")},
		{"./api/archivebase", []string{module}},
		{"./internal/archive/http", []string{module + "internal/archive/postgres/", module + "internal/archive/blob/"}},
		{"./internal/archive/postgres", []string{module + "internal/archive/http/", module + "internal/web/"}},
		{"./cmd/rescratch-discovery", []string{module + "internal/scheduler/"}},
		{"./cmd/rescratch-web", []string{module + "internal/archive/"}},
		{"./internal/web/...", []string{module + "internal/archive/"}},
		{"./api/...", []string{module + "internal/", "database/sql"}},
		{"./internal/archive/blob", []string{"database/sql"}},
		{"./internal/discovery", append(slices.Clone(kernelImportRules), module+"api/", module+"internal/archive/", module+"internal/executor/", module+"internal/web/")},
		{"./internal/executor/...", []string{module + "internal/discovery/"}},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			for line := range strings.Lines(goList(t, "-deps", "-f", "{{.ImportPath}} {{.Standard}}", tc.pattern)) {
				fields := strings.Fields(line)
				if len(fields) != 2 {
					t.Fatalf("unexpected go list output: %s", line)
				}
				pkg := fields[0]
				if tc.pattern == "./internal/archive" && fields[1] == "false" && pkg != module+"internal/archive" && pkg != module+"api/archivebase" {
					t.Errorf("archive kernel depends on %s", pkg)
				}
				if tc.pattern == "./api/archivebase" && pkg == module+"api/archivebase" {
					continue
				}
				if forbiddenImport(pkg, tc.forbidden) {
					t.Errorf("%s imports %s", tc.pattern, pkg)
				}
			}
		})
	}
}

func TestPackageLayout(t *testing.T) {
	allowed := strings.Fields(`
	cmd/rescratch cmd/rescratch-archive cmd/rescratch-web cmd/rescratch-discovery
	cmd/rescratch-executor cmd/rescratch-scheduler
	api/archive api/archivebase api/executor api/history api/scheduler api/web config migrations
	internal/archive internal/archive/blob internal/archive/http internal/archive/postgres internal/discovery internal/discovery/coreclient internal/discovery/history internal/discovery/postgres
	internal/executor internal/executor/handler internal/executor/http
	internal/scheduler internal/scheduler/http internal/scheduler/postgres internal/scheduler/siteconfig
	internal/integration/executorarchive internal/integration/webarchive internal/postgres internal/server
	internal/batch internal/source internal/source/scratch internal/executor/upstream internal/executor/upstream/scratch internal/executor/plan internal/executor/collect internal/executor/history internal/executor/service internal/executor/hplb
	internal/testpostgres internal/web/query internal/web/http internal/web/export internal/web/blobstream tools/package`)
	for _, pkg := range strings.Fields(goList(t, "./...")) {
		if !slices.Contains(allowed, strings.TrimPrefix(pkg, module)) {
			t.Errorf("unexpected package %s", pkg)
		}
	}
}
