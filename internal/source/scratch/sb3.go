package scratch

import "encoding/json"

type sb3Asset struct {
	MD5Ext     json.RawMessage `json:"md5ext"`
	AssetID    string          `json:"assetId"`
	DataFormat string          `json:"dataFormat"`
}

type SB3Target struct {
	Costumes []sb3Asset
	Sounds   []sb3Asset
}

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
