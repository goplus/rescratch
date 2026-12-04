package scratch

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"slices"
)

// SourceLayout 返回源码文件名和需要从上游获取的外部素材。
func SourceLayout(data []byte) (string, []string, error) {
	switch {
	case bytes.HasPrefix(data, []byte("ScratchV01")) || bytes.HasPrefix(data, []byte("ScratchV02")):
		return "project.sb", nil, nil
	case bytes.HasPrefix(data, []byte("PK\x03\x04")):
		archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return "", nil, err
		}
		for _, file := range archive.File {
			if file.Name == "project.json" && !file.FileInfo().IsDir() {
				return "project.sb2", nil, nil
			}
		}
		return "", nil, errors.New("Scratch 2 archive has no project.json")
	case bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")):
		type asset struct {
			MD5Ext     json.RawMessage `json:"md5ext"`
			AssetID    string          `json:"assetId"`
			DataFormat string          `json:"dataFormat"`
		}
		type target struct {
			Costumes []asset
			Sounds   []asset
		}
		var project struct {
			Targets []target
			scratch2Target
		}
		if err := json.Unmarshal(data, &project); err != nil {
			return "", nil, err
		}
		var names []string
		if project.Targets == nil {
			if project.Name == "" {
				return "", nil, errors.New("unrecognized Scratch JSON project")
			}
			names = project.assetNames(nil)
		}
		for _, target := range project.Targets {
			for _, group := range [][]asset{target.Costumes, target.Sounds} {
				for _, asset := range group {
					var name string
					if asset.MD5Ext == nil {
						name = asset.AssetID + "." + asset.DataFormat
					} else if err := json.Unmarshal(asset.MD5Ext, &name); err != nil {
						name = ""
					}
					names = append(names, name)
				}
			}
		}
		slices.Sort(names)
		return "project.json", slices.Compact(names), nil
	default:
		return "project.bin", nil, nil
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
