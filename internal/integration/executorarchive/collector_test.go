package executorarchive_test

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/collect"
)

func objectOf(data []byte) archiveapi.Object {
	return archiveapi.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
}

func upstreamGate(t *testing.T) *collect.RateGate {
	t.Helper()
	gate, err := collect.NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

func scratchFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("../../../testdata/m1/scratch", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}
