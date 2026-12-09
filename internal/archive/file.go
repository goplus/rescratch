package archive

type RepositoryFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// File is the entry used by snapshot trees and decisions.
type File = RepositoryFile
