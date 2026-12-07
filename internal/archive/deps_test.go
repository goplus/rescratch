package archive

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

var forbiddenImports = []string{
	"database/sql",
	"net/http",
	"github.com/lib/pq",
	"github.com/goplus/rescratch/api/",
}

func TestArchiveImports(t *testing.T) {
	// DepOnly 排除被检查的 archive 包本身，保留直接和间接依赖。
	cmd := exec.Command("go", "list", "-deps", "-f", `{{if .DepOnly}}{{.Standard}} {{.ImportPath}}{{end}}`, "./internal/archive")
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, &stderr)
	}
	for line := range strings.Lines(string(output)) {
		standard, path, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok {
			continue
		}
		if standard == "false" {
			t.Errorf("archive 命中非标准库依赖: %s", path)
			continue
		}
		for _, forbidden := range forbiddenImports {
			pkg := strings.TrimSuffix(forbidden, "/")
			if path == pkg || strings.HasPrefix(path, pkg+"/") {
				t.Errorf("archive 命中禁止依赖: %s", path)
			}
		}
	}
}

func TestAdapterImports(t *testing.T) {
	for _, tc := range []struct {
		pattern   string
		forbidden []string
	}{
		{"./api/...", []string{"github.com/goplus/rescratch/internal/", "database/sql"}},
		{"./internal/archive/blob", []string{"database/sql"}},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			cmd := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", tc.pattern)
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
