package scratch

import (
	"archive/zip"
	"bytes"
	"slices"
	"testing"
)

func TestInspectSourceScratch2Layers(t *testing.T) {
	raw := []byte(`{"objName":"Stage","penLayerMD5":"pen.png","costumes":[{"baseLayerMD5":"base.png","textLayerMD5":"text.png"}],"children":[{"objName":"Sprite","costumes":[{"baseLayerMD5":"base.png"}],"sounds":[{"md5":"audio.wav"}]},{"sounds":[{"md5":"ignored.wav"}]}]}`)
	format, names, err := InspectSource(raw)
	if err != nil || format != "scratch2_json" || !slices.Equal(names, []string{"audio.wav", "base.png", "pen.png", "text.png"}) {
		t.Fatal(format, names, err)
	}
}

func TestInspectSourceInvalidProjects(t *testing.T) {
	for _, raw := range []string{"{", "{}", "PK\x03\x04broken"} {
		if _, _, err := InspectSource([]byte(raw)); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	for _, path := range []string{"nested/project.json", "project.json"} {
		var buf bytes.Buffer
		z := zip.NewWriter(&buf)
		f, err := z.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte(`{"targets":[]}`)); err != nil {
			t.Fatal(err)
		}
		if err = z.Close(); err != nil {
			t.Fatal(err)
		}
		if _, _, err = InspectSource(buf.Bytes()); err == nil {
			t.Errorf("accepted invalid Scratch 2 package %s", path)
		}
	}
	if format, _, err := InspectSource([]byte("other")); err != nil || format != "unknown" {
		t.Fatal(format, err)
	}
}
