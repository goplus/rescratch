package scratch

import "path"

// SupportsExportFormat 判断导出清单中的格式值是否合法。unknown 表示按原始字节归档。
func SupportsExportFormat(format string) bool {
	switch format {
	case "scratch3_json", "scratch2_json", "sb2_zip", "scratch1_binary", "unknown":
		return true
	}
	return false
}

// SourcePath 返回源码在仓库快照和导出包中的文件名。
func SourcePath(format string) string {
	name, _ := SourceFile(format)
	return name
}

// SourceFile 返回原始项目格式的归档文件名与下载 MIME 类型。
// 未识别格式保留原字节，以通用二进制文件提供下载。
func SourceFile(format string) (string, string) {
	switch format {
	case "scratch3_json", "scratch2_json":
		return "project.json", "application/json"
	case "sb2_zip":
		return "project.sb2", "application/zip"
	case "scratch1_binary":
		return "project.sb", "application/octet-stream"
	default:
		return "project.bin", "application/octet-stream"
	}
}

func AssetContentType(name string) string {
	switch path.Ext(name) {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".svg":
		return "image/svg+xml"
	case ".wav":
		return "audio/wav"
	case ".mp3":
		return "audio/mpeg"
	default:
		return "application/octet-stream"
	}
}

// MaxNativeJSONBytes 限制服务端转换和 CLI 复核时读取的原始 JSON 大小。
const MaxNativeJSONBytes = 64 << 20

// NativeExtension 返回原生作品扩展名，不支持的格式返回空串。
func NativeExtension(format string) string {
	switch format {
	case "scratch3_json":
		return "sb3"
	case "sb2_zip", "scratch2_json":
		return "sb2"
	case "scratch1_binary":
		return "sb"
	}
	return ""
}
