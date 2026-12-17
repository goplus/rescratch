package scratch

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestRestoreSB2(t *testing.T) {
	pen, base, text, sound := strings.Repeat("a", 32)+".png", strings.Repeat("b", 32)+".svg", strings.Repeat("c", 32)+".png", strings.Repeat("d", 32)+".wav"
	source := `{"objName":"Stage","tempoBPM":96,"penLayerMD5":"` + pen + `","costumes":[{"baseLayerMD5":"` + base + `","baseLayerID":-1}],"children":[{"cmd":"timer"},{"objName":"Sprite","costumes":[{"baseLayerMD5":"` + base + `","textLayerMD5":"` + text + `"}],"sounds":[{"md5":"` + sound + `","soundID":-1}],"scripts":[[9007199254740993]]}]}`
	data, names, err := RestoreSB2([]byte(source))
	if err != nil || !reflect.DeepEqual(names, map[string]string{pen: "0.png", base: "1.svg", text: "2.png", sound: "0.wav"}) {
		t.Fatalf("%v %v", names, err)
	}
	type costume struct {
		BaseLayerID, TextLayerID   int
		BaseLayerMD5, TextLayerMD5 string
	}
	var result struct {
		PenLayerMD5 string
		TempoBPM    int
		PenLayerID  *int
		Costumes    []costume
		Children    []struct {
			Cmd      string
			Costumes []costume
			Sounds   []struct {
				SoundID *int
				MD5     string
			}
			Scripts json.RawMessage
		}
	}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	child := result.Children[1]
	if result.TempoBPM != 96 || result.Children[0].Cmd != "timer" || string(child.Scripts) != "[[9007199254740993]]" {
		t.Fatalf("unrelated fields changed: %s", data)
	}
	if result.PenLayerID == nil || *result.PenLayerID != 0 || result.PenLayerMD5 != names[pen] {
		t.Fatalf("wrong pen reference: %s", data)
	}
	stageCostume, spriteCostume := result.Costumes[0], child.Costumes[0]
	if stageCostume.BaseLayerID != 1 || stageCostume.BaseLayerMD5 != names[base] || spriteCostume.BaseLayerID != 1 || spriteCostume.BaseLayerMD5 != names[base] || spriteCostume.TextLayerID != 2 || spriteCostume.TextLayerMD5 != names[text] {
		t.Fatalf("wrong costume references: %s", data)
	}
	if child.Sounds[0].SoundID == nil || *child.Sounds[0].SoundID != 0 || child.Sounds[0].MD5 != names[sound] {
		t.Fatalf("wrong sound reference: %s", data)
	}
}

func TestRestoreSB2DefaultsForLegacyStage(t *testing.T) {
	data, _, err := RestoreSB2([]byte(`{"objName":"Stage","children":[],"costumes":[],"currentCostumeIndex":0}`))
	if err != nil || !strings.Contains(string(data), `"penLayerMD5":null`) || !strings.Contains(string(data), `"tempoBPM":60`) {
		t.Fatalf("incomplete stage: %s %v", data, err)
	}
}

func TestRestoreSB2RejectsInvalidReferences(t *testing.T) {
	for _, source := range []string{
		`{"objName":"Stage"} {}`,
		`{"children":[]}`,
		`{"objName":"Stage","penLayerMD5":"../pen.png"}`,
		`{"objName":"Stage","costumes":{}}`,
		`{"objName":"Stage","costumes":[{}]}`,
		`{"objName":"Stage","costumes":[{"baseLayerMD5":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg","textLayerMD5":42}]}`,
		`{"objName":"Stage","children":{}}`,
		`{"objName":"Stage","costumes":[{"baseLayerMD5":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.wav"}],"sounds":[{"md5":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.wav"}]}`,
		`{"objName":"Stage","children":[{"objName":"Sprite","sounds":[{"md5":"invalid.wav"}]}]}`,
	} {
		if _, _, err := RestoreSB2([]byte(source)); err != ErrInvalidProject {
			t.Errorf("RestoreSB2(%s): got %v, want ErrInvalidProject", source, err)
		}
	}
}
