package repository

import (
	"encoding/json"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

type ObjectQuery struct {
	Algorithm archiveapi.HashAlgorithm `json:"algorithm"`
	Digest    string                   `json:"digest"`
}

type ObjectCheckRequest struct {
	Objects []ObjectQuery `json:"objects"`
}

type AvailableObject struct {
	ObjectQuery
	Object
}

type Object = archiveapi.Object

type ObjectCheckResponse struct {
	Available []AvailableObject `json:"available"`
	Missing   []ObjectQuery     `json:"missing"`
}

// CommitRequest 保留父提交字段的三种状态：未提供、显式 null 或提交编号。
type CommitRequest struct {
	Mode           archiveapi.CommitMode `json:"mode"`
	ExpectedHead   json.RawMessage       `json:"expectedHead,omitempty"`
	ParentCommitID json.RawMessage       `json:"parentCommitId,omitempty"`
	Files          []CommitFile          `json:"files"`
	Message        *string               `json:"message,omitempty"`
}

type CommitFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   *int64 `json:"size"`
}

type CommitReceipt struct {
	OperationID      string  `json:"operationId"`
	CommitID         string  `json:"commitId"`
	TreeDigest       string  `json:"treeDigest"`
	Ref              *string `json:"ref"`
	PreviousCommitID *string `json:"previousCommitId"`
}
