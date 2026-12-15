package scratch

import (
	"bytes"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
)

// 缩略图 URL 中的 _480x360.png 只是请求意图；上游可能返回更大的动画 WebP。
const (
	MaxThumbnailPixels = 4 << 20
	MaxThumbnailSide   = 4096
	MaxThumbnailSVG    = 2 << 20
)

// ErrInvalidThumbnail 表示缩略图内容损坏、尺寸超限或 SVG 结构不符合归档要求。
var ErrInvalidThumbnail = errors.New("invalid thumbnail")

// ErrUnsupportedThumbnail 表示内容像图片但容器暂不支持解析。调用方可以保存原始字节，
// 但不得把它作为可内联的图片返回。
var ErrUnsupportedThumbnail = errors.New("unsupported thumbnail")

// Thumbnail 描述缩略图的容器格式与尺寸。未知容器的尺寸为零。
// SVG 按轴取可解析的声明值，再回退到 viewBox 对应轴；仍未知的轴为零。
// SVG 返回值不是浏览器渲染尺寸，也不按宽高比例推算。
type Thumbnail struct {
	Format string
	Width  int
	Height int
}

// CheckThumbnail 校验缩略图容器和画布尺寸。PNG、JPEG 和 GIF 完整解码；
// WebP 只解析头部，标准库不支持解码 WebP，动画缩略图也无法逐帧校验。
// SVG 只做结构校验并永不内联；未知但像图片的容器返回 ErrUnsupportedThumbnail。
func CheckThumbnail(data []byte) (Thumbnail, error) {
	if isSVGCandidate(data) {
		return checkSVG(data)
	}
	switch {
	case bytes.HasPrefix(data, []byte("\x89PNG\r\n\x1a\n")):
		config, err := png.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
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
	case looksLikeUnsupportedImage(data):
		return Thumbnail{Format: "unknown"}, ErrUnsupportedThumbnail
	default:
		return Thumbnail{}, ErrInvalidThumbnail
	}
}

func thumbnailOf(format string, width, height int) (Thumbnail, error) {
	if width <= 0 || height <= 0 || width > MaxThumbnailSide || height > MaxThumbnailSide || width > MaxThumbnailPixels/height {
		return Thumbnail{}, ErrInvalidThumbnail
	}
	return Thumbnail{Format: format, Width: width, Height: height}, nil
}

func isSVGCandidate(data []byte) bool {
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	data = bytes.TrimSpace(data)
	return bytes.HasPrefix(data, []byte("<"))
}

func checkSVG(data []byte) (Thumbnail, error) {
	if len(data) > MaxThumbnailSVG {
		return Thumbnail{}, ErrInvalidThumbnail
	}
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	d := xml.NewDecoder(bytes.NewReader(data))
	depth := 0
	root := false
	var width, height int
	for {
		offset := d.InputOffset()
		token, err := d.Token()
		if err == io.EOF {
			if !root || depth != 0 {
				return Thumbnail{}, ErrInvalidThumbnail
			}
			return Thumbnail{Format: "svg", Width: width, Height: height}, nil
		}
		if err != nil {
			return Thumbnail{}, ErrInvalidThumbnail
		}
		switch t := token.(type) {
		case xml.Directive:
			// encoding/xml 不展开 DTD 或外部实体；这里仍拒绝，避免下游解析器加载它们。
			return Thumbnail{}, ErrInvalidThumbnail
		case xml.StartElement:
			attrs := make(map[xml.Name]struct{}, len(t.Attr))
			for _, attr := range t.Attr {
				if _, exists := attrs[attr.Name]; exists {
					return Thumbnail{}, ErrInvalidThumbnail
				}
				attrs[attr.Name] = struct{}{}
			}
			if depth == 0 {
				if root || t.Name.Local != "svg" || t.Name.Space != "http://www.w3.org/2000/svg" {
					return Thumbnail{}, ErrInvalidThumbnail
				}
				root = true
				var viewBox string
				for _, attr := range t.Attr {
					if attr.Name.Space != "" {
						continue
					}
					switch attr.Name.Local {
					case "width":
						width = svgLength(attr.Value)
					case "height":
						height = svgLength(attr.Value)
					case "viewBox":
						viewBox = attr.Value
					}
				}
				if width == 0 || height == 0 {
					viewBoxWidth, viewBoxHeight := svgViewBox(viewBox)
					if width == 0 {
						width = viewBoxWidth
					}
					if height == 0 {
						height = viewBoxHeight
					}
				}
			}
			depth++
		case xml.EndElement:
			if depth == 0 {
				return Thumbnail{}, ErrInvalidThumbnail
			}
			depth--
		case xml.CharData:
			if depth == 0 && strings.TrimSpace(string(t)) != "" {
				return Thumbnail{}, ErrInvalidThumbnail
			}
		case xml.ProcInst:
			if t.Target != "xml" || offset != 0 {
				return Thumbnail{}, ErrInvalidThumbnail
			}
		}
	}
}

func svgLength(value string) int {
	value = strings.TrimSpace(value)
	if strings.HasSuffix(value, "px") {
		value = strings.TrimSpace(strings.TrimSuffix(value, "px"))
	}
	n, err := strconv.ParseFloat(value, 64)
	// SVG 不解码为像素，只受字节上限约束；超出 int 可表达范围的尺寸记为未知。
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n <= 0 || n >= float64(math.MaxInt) {
		return 0
	}
	return int(n + 0.5)
}

func svgViewBox(value string) (int, int) {
	parts := strings.Fields(strings.ReplaceAll(value, ",", " "))
	if len(parts) != 4 {
		return 0, 0
	}
	return svgLength(parts[2]), svgLength(parts[3])
}

func looksLikeUnsupportedImage(data []byte) bool {
	if strings.HasPrefix(http.DetectContentType(data), "image/") {
		return true
	}
	// ISO-BMFF image brands cover AVIF/HEIF variants that net/http does not sniff.
	if len(data) < 8 || string(data[4:8]) != "ftyp" {
		return false
	}
	header := 8
	size := uint64(binary.BigEndian.Uint32(data[:4]))
	switch size {
	case 0:
		size = uint64(len(data))
	case 1:
		header = 16
		if len(data) < header {
			return false
		}
		size = binary.BigEndian.Uint64(data[8:16])
	}
	if size < uint64(header+8) || size > uint64(len(data)) || (size-uint64(header))%4 != 0 {
		return false
	}
	switch string(data[header : header+4]) {
	case "avif", "avis", "heic", "heix", "hevc", "hevx", "mif1", "msf1":
		return true
	}
	return false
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
