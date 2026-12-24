package archive

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
)

var assetFile = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)

// AssetReceipt 是指定作品版本对单个素材的核验结果。只有文件清单与已校验对象一致时才返回对象。
type AssetReceipt struct {
	ProjectID int64   `json:"projectId"`        // 作品编号
	VersionID string  `json:"versionId"`        // 源码指纹
	MD5Ext    string  `json:"md5ext"`           // 素材文件名
	CommitID  string  `json:"commitId"`         // 该版本当前使用的快照
	RepoID    string  `json:"repoId"`           // 对象所属仓库
	Object    *Object `json:"object,omitempty"` // 未修复时为空
}

// AssetReference 查询指定版本，即使作品后来更新，也不改查最新版本。
func (c Client) AssetReference(ctx context.Context, id int64, version, name string) (AssetReceipt, error) {
	return c.assetRequest(ctx, http.MethodGet, id, version, name, nil)
}

// RepairAsset 将已上传并核验的对象加入既有版本，重投相同对象不会产生新的提交。
func (c Client) RepairAsset(ctx context.Context, id int64, version, name string, obj Object) (AssetReceipt, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return AssetReceipt{}, err
	}
	return c.assetRequest(ctx, http.MethodPut, id, version, name, raw)
}

func (c Client) assetRequest(ctx context.Context, method string, id int64, version, name string, body []byte) (AssetReceipt, error) {
	if id <= 0 || !objectDigest.MatchString(version) || !assetFile.MatchString(name) {
		return AssetReceipt{}, errors.New("invalid asset reference")
	}
	var r AssetReceipt
	err := c.call(ctx, method, id, "/versions/"+version+"/assets/"+name, body, &r)
	if err == nil && (r.ProjectID != id || r.VersionID != version || r.MD5Ext != name || r.RepoID == "" || r.CommitID == "" ||
		method == http.MethodPut && r.Object == nil || r.Object != nil && (!objectDigest.MatchString(r.Object.SHA256) || r.Object.Size < 0)) {
		return AssetReceipt{}, &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("unexpected asset receipt")}
	}
	return r, err
}
