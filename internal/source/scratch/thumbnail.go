package scratch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"image/gif"
	"image/jpeg"
	"image/png"
)

// Scratch 的缩略图端点在响应头里标 PNG，实际会直接返回 PNG、GIF 或 WebP，
// 甚至用 application/octet-stream 包裹 WebP，因此一律按内容而不是响应头识别。
const (
	MaxThumbnailWidth  = 480
	MaxThumbnailHeight = 360
)

// ErrInvalidThumbnail 表示缩略图不是受支持的容器，或尺寸超出接口上限。
var ErrInvalidThumbnail = errors.New("invalid thumbnail")

// Thumbnail 描述已校验缩略图的容器格式与像素尺寸。
type Thumbnail struct {
	Format string
	Width  int
	Height int
}

// CheckThumbnail 校验缩略图容器和画布尺寸。PNG、JPEG 和 GIF 完整解码；
// WebP 只解析头部，标准库不支持解码 WebP，动画缩略图也无法逐帧校验。
func CheckThumbnail(data []byte) (Thumbnail, error) {
	switch {
	case bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n")):
		config, err := png.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		// 先按声明的画布尺寸拒绝，再完整解码：否则超尺寸的图片会在解码时占满内存。
		thumbnail, err := thumbnailOf("png", config.Width, config.Height)
		if err != nil {
			return Thumbnail{}, err
		}
		if _, err := png.Decode(bytes.NewReader(data)); err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		return thumbnail, nil
	case bytes.HasPrefix(data, []byte("\xff\xd8\xff")):
		config, err := jpeg.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		thumbnail, err := thumbnailOf("jpeg", config.Width, config.Height)
		if err != nil {
			return Thumbnail{}, err
		}
		if _, err := jpeg.Decode(bytes.NewReader(data)); err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		return thumbnail, nil
	case bytes.HasPrefix(data, []byte("GIF87a")), bytes.HasPrefix(data, []byte("GIF89a")):
		config, err := gif.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		thumbnail, err := thumbnailOf("gif", config.Width, config.Height)
		if err != nil {
			return Thumbnail{}, err
		}
		if _, err := gif.Decode(bytes.NewReader(data)); err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		return thumbnail, nil
	case isWebP(data):
		width, height, err := webPDimensions(data)
		if err != nil {
			return Thumbnail{}, err
		}
		return thumbnailOf("webp", width, height)
	default:
		return Thumbnail{}, ErrInvalidThumbnail
	}
}

func thumbnailOf(format string, width, height int) (Thumbnail, error) {
	if width <= 0 || height <= 0 || width > MaxThumbnailWidth || height > MaxThumbnailHeight {
		return Thumbnail{}, ErrInvalidThumbnail
	}
	return Thumbnail{Format: format, Width: width, Height: height}, nil
}

func isWebP(data []byte) bool {
	return len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP"
}

// webPDimensions 读取画布尺寸：带扩展信息的图取 VP8X 画布，静态图取 VP8 或 VP8L 帧头。
func webPDimensions(data []byte) (int, int, error) {
	for offset := 12; offset+8 <= len(data); {
		kind := string(data[offset : offset+4])
		size := int(binary.LittleEndian.Uint32(data[offset+4 : offset+8]))
		body := offset + 8
		if size <= 0 || body+size > len(data) {
			return 0, 0, ErrInvalidThumbnail
		}
		chunk := data[body : body+size]
		switch kind {
		case "VP8X":
			if len(chunk) < 10 {
				return 0, 0, ErrInvalidThumbnail
			}
			return 1 + int(chunk[4]) + int(chunk[5])<<8 + int(chunk[6])<<16,
				1 + int(chunk[7]) + int(chunk[8])<<8 + int(chunk[9])<<16, nil
		case "VP8 ":
			if len(chunk) < 10 || chunk[3] != 0x9d || chunk[4] != 0x01 || chunk[5] != 0x2a {
				return 0, 0, ErrInvalidThumbnail
			}
			return int(binary.LittleEndian.Uint16(chunk[6:8]) & 0x3fff),
				int(binary.LittleEndian.Uint16(chunk[8:10]) & 0x3fff), nil
		case "VP8L":
			if len(chunk) < 5 || chunk[0] != 0x2f {
				return 0, 0, ErrInvalidThumbnail
			}
			bits := binary.LittleEndian.Uint32(chunk[1:5])
			return int(bits&0x3fff) + 1, int(bits>>14&0x3fff) + 1, nil
		}
		offset = body + size
		if size%2 == 1 {
			offset++
		}
	}
	return 0, 0, ErrInvalidThumbnail
}
