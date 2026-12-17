package scratch

import "encoding/json"

type sb3Asset struct {
	MD5Ext     json.RawMessage `json:"md5ext"`
	AssetID    string          `json:"assetId"`
	DataFormat string          `json:"dataFormat"`
}

// SB3Target 包含解析舞台和角色素材引用所需的字段。
type SB3Target struct {
	Costumes []sb3Asset
	Sounds   []sb3Asset
}

// SB3AssetNames 提取各目标的造型和声音文件名。
func SB3AssetNames(targets []SB3Target) []string {
	var names []string
	for _, target := range targets {
		for _, group := range [][]sb3Asset{target.Costumes, target.Sounds} {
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
	return names
}
