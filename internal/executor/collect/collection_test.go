package collect

import (
	"context"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/source/scratch"
)

type testGate struct{ attempted atomic.Int64 }

func (g *testGate) Wait(context.Context) error                                          { g.attempted.Add(1); return nil }
func (*testGate) Observe(upstream.RequestAttempt, time.Duration) *upstream.ControlEvent { return nil }

func TestSourceLayoutKeepsSB2EmbeddedAssets(t *testing.T) {
	data, err := os.ReadFile("../../../testdata/m1/scratch/project.sb2")
	if err != nil {
		t.Fatal(err)
	}
	name, assets, err := scratch.InspectSource(data)
	if err != nil || name != "sb2_zip" || len(assets) != 0 {
		t.Fatalf("Scratch 2 layout: format = %q, external assets = %v, error = %v", name, assets, err)
	}
	if _, _, err := scratch.InspectSource(data[:8]); err == nil {
		t.Fatal("truncated Scratch 2 archive accepted")
	}
}

func TestSB3AssetReferenceFallback(t *testing.T) {
	data := []byte(`{"targets":[{"costumes":[{"assetId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","dataFormat":"svg"}],
		"sounds":[{"assetId":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","dataFormat":"wav"},
		{"md5ext":"../invalid","assetId":"cccccccccccccccccccccccccccccccc","dataFormat":"wav"}]}]}`)
	_, names, err := scratch.InspectSource(data)
	want := []string{"../invalid", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.wav"}
	if err != nil || !slices.Equal(names, want) {
		t.Fatalf("asset references = %v, err = %v, want %v", names, err, want)
	}
}
