package archive

import "github.com/goplus/rescratch/api/archivebase"

type ObjectQuery struct {
	Algorithm archivebase.HashAlgorithm `json:"algorithm"`
	Digest    string                    `json:"digest"`
}

type ObjectCheckRequest struct {
	Objects []ObjectQuery `json:"objects"`
}

type AvailableObject struct {
	ObjectQuery
	Object
}

type ObjectCheckResponse struct {
	Available []AvailableObject `json:"available"`
	Missing   []ObjectQuery     `json:"missing"`
}
