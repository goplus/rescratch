package scratch

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
)

// InspectSource returns the original format and sorted, unique external assets.
// Packaged projects keep their embedded files in the original byte stream.
func InspectSource(data []byte) (string, []string, error) {
	switch {
	case bytes.HasPrefix(data, []byte("ScratchV01")) || bytes.HasPrefix(data, []byte("ScratchV02")):
		return "scratch1_binary", nil, nil
	case bytes.HasPrefix(data, []byte("PK\x03\x04")):
		archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return "", nil, err
		}
		for _, file := range archive.File {
			if file.Name == "project.json" && !file.FileInfo().IsDir() {
				if file.UncompressedSize64 > MaxNativeJSONBytes {
					return "", nil, ErrInvalidProject
				}
				body, err := file.Open()
				if err != nil {
					return "", nil, err
				}
				defer body.Close()
				raw, err := io.ReadAll(io.LimitReader(body, MaxNativeJSONBytes+1))
				var stage struct {
					Name string `json:"objName"`
				}
				if err != nil || len(raw) > MaxNativeJSONBytes || json.Unmarshal(raw, &stage) != nil || stage.Name == "" {
					return "", nil, ErrInvalidProject
				}
				return "sb2_zip", nil, nil
			}
		}
		return "", nil, errors.New("Scratch 2 archive has no project.json")
	case bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")):
		var project struct {
			Targets []SB3Target
			scratch2Target
		}
		if err := json.Unmarshal(data, &project); err != nil {
			return "", nil, err
		}
		format := "scratch3_json"
		var names []string
		if project.Targets == nil {
			if project.Name == "" {
				return "", nil, errors.New("unrecognized Scratch JSON project")
			}
			format = "scratch2_json"
			names = project.assetNames(nil)
		} else {
			names = SB3AssetNames(project.Targets)
		}
		slices.Sort(names)
		return format, slices.Compact(names), nil
	default:
		return "unknown", nil, nil
	}
}

type scratch2Target struct {
	Name     string `json:"objName"`
	Costumes []struct {
		Base string `json:"baseLayerMD5"`
		Text string `json:"textLayerMD5"`
	}
	Sounds []struct {
		MD5 string `json:"md5"`
	}
	Children []scratch2Target
	PenLayer string `json:"penLayerMD5"`
}

func (t scratch2Target) assetNames(names []string) []string {
	if t.PenLayer != "" {
		names = append(names, t.PenLayer)
	}
	for _, costume := range t.Costumes {
		names = append(names, costume.Base)
		if costume.Text != "" {
			names = append(names, costume.Text)
		}
	}
	for _, sound := range t.Sounds {
		names = append(names, sound.MD5)
	}
	for _, child := range t.Children {
		if child.Name != "" {
			names = child.assetNames(names)
		}
	}
	return names
}
