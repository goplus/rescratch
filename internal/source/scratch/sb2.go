package scratch

import (
	"bytes"
	"encoding/json"
	"errors"
	"path"
	"strconv"
)

var ErrInvalidProject = errors.New("invalid Scratch project or asset reference")

type sb2Assets struct {
	images, sounds int
	ids            map[string]int
}

func sb2Filename(name string, id int) string {
	return strconv.Itoa(id) + path.Ext(name)
}

func (a *sb2Assets) assign(obj map[string]any, key, id string, optional bool) error {
	name, ok := obj[key].(string)
	if optional && (obj[key] == nil || ok && name == "") {
		return nil
	}
	if !ValidMD5Ext(name) {
		return ErrInvalidProject
	}
	index, exists := a.ids[name]
	if !exists {
		next := &a.images
		if id == "soundID" {
			next = &a.sounds
		}
		index = *next
		a.ids[name] = index
		(*next)++
	}
	obj[id] = index
	// Scratch VM 按 ID 读取，sb2xbp 按 MD5 字段的字面文件名读取。
	obj[key] = sb2Filename(name, index)
	return nil
}

func (a *sb2Assets) target(obj map[string]any) error {
	for _, key := range []string{"costumes", "sounds"} {
		items, ok := obj[key].([]any)
		if !ok && obj[key] != nil {
			return ErrInvalidProject
		}
		for _, item := range items {
			fields, _ := item.(map[string]any)
			if key == "sounds" {
				if err := a.assign(fields, "md5", "soundID", false); err != nil {
					return err
				}
				continue
			}
			if err := a.assign(fields, "baseLayerMD5", "baseLayerID", false); err != nil {
				return err
			}
			if err := a.assign(fields, "textLayerMD5", "textLayerID", true); err != nil {
				return err
			}
		}
	}
	return nil
}

// RestoreSB2 重建 SB2 源码，并返回原始素材名到包内编号文件名的映射。
func RestoreSB2(data []byte) ([]byte, map[string]string, error) {
	var stage map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if !json.Valid(data) || decoder.Decode(&stage) != nil {
		return nil, nil, ErrInvalidProject
	}
	if name, _ := stage["objName"].(string); name == "" {
		return nil, nil, ErrInvalidProject
	}
	if _, ok := stage["penLayerMD5"]; !ok {
		stage["penLayerMD5"] = nil
	}
	if _, ok := stage["tempoBPM"]; !ok {
		stage["tempoBPM"] = 60
	}
	assets := sb2Assets{ids: make(map[string]int)}
	if err := assets.assign(stage, "penLayerMD5", "penLayerID", true); err != nil {
		return nil, nil, err
	}
	if err := assets.target(stage); err != nil {
		return nil, nil, err
	}
	children, ok := stage["children"].([]any)
	if !ok && stage["children"] != nil {
		return nil, nil, ErrInvalidProject
	}
	for _, child := range children {
		sprite, _ := child.(map[string]any)
		if name, _ := sprite["objName"].(string); name != "" {
			if err := assets.target(sprite); err != nil {
				return nil, nil, err
			}
		}
	}
	output, err := json.Marshal(stage)
	names := make(map[string]string, len(assets.ids))
	used := make(map[string]bool, len(assets.ids))
	for name, id := range assets.ids {
		filename := sb2Filename(name, id)
		if used[filename] {
			return nil, nil, ErrInvalidProject
		}
		used[filename] = true
		names[name] = filename
	}
	return output, names, err
}
