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
