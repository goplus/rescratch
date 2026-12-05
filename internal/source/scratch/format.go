package scratch

import "path"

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
