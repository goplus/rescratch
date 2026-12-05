package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/goplus/rescratch/model"
)

var (
	identifierPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	sha256Pattern     = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

// ValidIdentifier 检查仓库或提交编号是否可以作为路径的一段。
func ValidIdentifier(id string) bool { return identifierPattern.MatchString(id) }

// ValidateManifest 使用与提交快照相同的文件清单规则。
func ValidateManifest(files []model.RepositoryFile) error {
	_, _, err := canonicalManifest(files)
	return err
}

func canonicalManifest(files []model.RepositoryFile) ([]byte, string, error) {
	if files == nil {
		return nil, "", fmt.Errorf("%w: files must be an array", ErrInvalidArgument)
	}
	sorted := slices.Clone(files)
	slices.SortFunc(sorted, func(a, b model.RepositoryFile) int {
		return strings.Compare(a.Path, b.Path)
	})
	paths := make(map[string]struct{}, len(sorted))
	for _, file := range sorted {
		if !validPath(file.Path) || !sha256Pattern.MatchString(file.SHA256) || file.Size < 0 {
			return nil, "", fmt.Errorf("%w: invalid file entry", ErrInvalidArgument)
		}
		if _, exists := paths[file.Path]; exists {
			return nil, "", fmt.Errorf("%w: duplicate file path", ErrInvalidArgument)
		}
		for end := strings.LastIndexByte(file.Path, '/'); end >= 0; end = strings.LastIndexByte(file.Path[:end], '/') {
			if _, exists := paths[file.Path[:end]]; exists {
				return nil, "", fmt.Errorf("%w: file and directory path conflict", ErrInvalidArgument)
			}
		}
		paths[file.Path] = struct{}{}
	}
	// 摘要以 Go JSON 的默认转义和 RepositoryFile 的字段顺序为准。
	encoded, err := json.Marshal(sorted)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(encoded)
	return encoded, hex.EncodeToString(digest[:]), nil
}

func validPath(path string) bool {
	if !utf8.ValidString(path) || strings.ContainsRune(path, '\\') || strings.ContainsFunc(path, unicode.IsControl) {
		return false
	}
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.EqualFold(segment, ".git") {
			return false
		}
	}
	return true
}
