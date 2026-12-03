// Package scratch 提供 Scratch 输入中共享的格式约束。
package scratch

import "regexp"

var md5extPattern = regexp.MustCompile(`^[0-9a-f]{32}[.][a-z0-9]{1,16}$`)

// ValidMD5Ext 完整匹配小写 MD5 和扩展名，不接受路径或二次编码。
func ValidMD5Ext(name string) bool { return md5extPattern.MatchString(name) }
