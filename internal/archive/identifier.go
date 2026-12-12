package archive

import (
	"regexp"
	"strconv"
)

var (
	identifierPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	sha256Pattern     = regexp.MustCompile(`^[a-f0-9]{64}$`)
	md5Pattern        = regexp.MustCompile(`^[a-f0-9]{32}$`)
)

func ValidIdentifier(id string) bool { return identifierPattern.MatchString(id) }
func ValidSHA256(value string) bool  { return sha256Pattern.MatchString(value) }
func ValidMD5(value string) bool     { return md5Pattern.MatchString(value) }

const ProjectRepoPrefix = "scratch-"

func ProjectRepoID(id int64) string { return ProjectRepoPrefix + strconv.FormatInt(id, 10) }
