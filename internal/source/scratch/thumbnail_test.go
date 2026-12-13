package scratch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"strings"
	"testing"
)

func frame(width, height int) image.Image {
	return image.NewRGBA(image.Rect(0, 0, width, height))
}

func pngBytes(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, frame(width, height)); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func jpegBytes(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, frame(width, height), nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func gifBytes(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := gif.Encode(&buf, frame(width, height), nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func webpChunk(kind string, body []byte) []byte {
	chunk := make([]byte, 8+len(body))
	copy(chunk, kind)
	binary.LittleEndian.PutUint32(chunk[4:8], uint32(len(body)))
	copy(chunk[8:], body)
	if len(body)%2 == 1 {
		chunk = append(chunk, 0)
	}
	return chunk
}

func webpFile(chunks ...[]byte) []byte {
	body := bytes.Join(chunks, nil)
	file := make([]byte, 12+len(body))
	copy(file, "RIFF")
	binary.LittleEndian.PutUint32(file[4:8], uint32(4+len(body)))
	copy(file[8:], "WEBP")
	copy(file[12:], body)
	return file
}

func vp8xChunk(width, height int) []byte {
	body := make([]byte, 10)
	body[4] = byte((width - 1) & 0xff)
	body[5] = byte((width - 1) >> 8 & 0xff)
	body[6] = byte((width - 1) >> 16 & 0xff)
	body[7] = byte((height - 1) & 0xff)
	body[8] = byte((height - 1) >> 8 & 0xff)
	body[9] = byte((height - 1) >> 16 & 0xff)
	return webpChunk("VP8X", body)
}

func vp8Chunk(width, height int) []byte {
	body := make([]byte, 10)
	body[3], body[4], body[5] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(body[6:8], uint16(width))
	binary.LittleEndian.PutUint16(body[8:10], uint16(height))
	return webpChunk("VP8 ", body)
}

func vp8lChunk(width, height int) []byte {
	body := make([]byte, 5)
	body[0] = 0x2f
	binary.LittleEndian.PutUint32(body[1:5], uint32(width-1)|uint32(height-1)<<14)
	return webpChunk("VP8L", body)
}

func TestCheckThumbnail(t *testing.T) {
	animated := webpFile(vp8xChunk(480, 360), webpChunk("ANIM", make([]byte, 6)), webpChunk("ANMF", make([]byte, 16)))
	for _, tc := range []struct {
		name       string
		data       []byte
		wantFormat string
		wantWidth  int
		wantHeight int
	}{
		{"png at the interface limit", pngBytes(t, 480, 360), "png", 480, 360},
		{"gif at the interface limit", gifBytes(t, 480, 360), "gif", 480, 360},
		{"jpeg at the interface limit", jpegBytes(t, 480, 360), "jpeg", 480, 360},
		{"animated webp at the interface limit", animated, "webp", 480, 360},
		{"animated webp above URL dimensions", webpFile(vp8xChunk(960, 720), webpChunk("ANIM", make([]byte, 6)), webpChunk("ANMF", make([]byte, 16))), "webp", 960, 720},
		{"webp large upstream canvas", webpFile(vp8xChunk(1793, 1346)), "webp", 1793, 1346},
		{"png at pixel limit", pngBytes(t, 2048, 2048), "png", 2048, 2048},
		{"png above pixel limit", pngBytes(t, 2049, 2048), "", 0, 0},
		{"webp above pixel limit", webpFile(vp8xChunk(2049, 2048)), "", 0, 0},
		{"lossy webp", webpFile(vp8Chunk(320, 240)), "webp", 320, 240},
		{"lossless webp", webpFile(vp8lChunk(200, 150)), "webp", 200, 150},
		{"png too wide", pngBytes(t, 4097, 1), "", 0, 0},
		{"png too tall", pngBytes(t, 1, 4097), "", 0, 0},
		{"gif too wide", gifBytes(t, 4097, 1), "", 0, 0},
		{"jpeg too tall", jpegBytes(t, 1, 4097), "", 0, 0},
		{"truncated png", pngBytes(t, 10, 10)[:20], "", 0, 0},
		{"truncated gif", gifBytes(t, 10, 10)[:20], "", 0, 0},
		{"jpeg header without payload", []byte("\xff\xd8\xff\xe0\x00\x10JFIF"), "", 0, 0},
		{"webp canvas too wide", webpFile(vp8xChunk(4097, 1)), "", 0, 0},
		{"webp canvas too tall", webpFile(vp8xChunk(1, 4097)), "", 0, 0},
		{"webp chunk beyond payload", webpFile(vp8xChunk(10, 10))[:20], "", 0, 0},
		{"webp without dimensions", webpFile(webpChunk("ANIM", make([]byte, 6))), "", 0, 0},
		{"riff container that is not webp", append([]byte("RIFF\x10\x00\x00\x00WAVE"), make([]byte, 8)...), "", 0, 0},
		{"svg", []byte("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"544px\" height=\"404px\"/>"), "svg", 544, 404},
		{"svg viewBox", []byte("<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 960 720\"/>"), "svg", 960, 720},
		{"svg without dimensions", []byte("<svg xmlns=\"http://www.w3.org/2000/svg\"/>"), "svg", 0, 0},
		{"svg viewBox before relative dimensions", []byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 720" width="100%" height="100%"/>`), "svg", 960, 720},
		{"svg absolute dimensions before viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="544px" height="404px" viewBox="0 0 960 720"/>`), "svg", 544, 404},
		{"svg viewBox before absolute dimensions", []byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 720" width="544" height="404"/>`), "svg", 544, 404},
		{"svg keeps absolute width with viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="544" height="100%" viewBox="0 0 960 720"/>`), "svg", 544, 720},
		{"svg keeps absolute height with viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="100%" height="404px" viewBox="0 0 960 720"/>`), "svg", 960, 404},
		{"svg fills missing height from viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 720" width="544px"/>`), "svg", 544, 720},
		{"svg fills missing width from viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 720" height="404"/>`), "svg", 960, 404},
		{"svg keeps width without viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="544" height="100%"/>`), "svg", 544, 0},
		{"svg keeps height without viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="100%" height="404"/>`), "svg", 0, 404},
		{"svg keeps width with invalid viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="544" viewBox="invalid"/>`), "svg", 544, 0},
		{"svg keeps height with invalid viewBox", []byte(`<svg xmlns="http://www.w3.org/2000/svg" height="404" viewBox="invalid"/>`), "svg", 0, 404},
		{"svg large canvas without raster decoding", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="8000" height="8000"/>`), "svg", 8000, 8000},
		{"svg BOM and XML declaration", []byte("\xef\xbb\xbf" + `<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"/>`), "svg", 0, 0},
		{"svg active content is retained for download", []byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"><script>alert(1)</script><foreignObject/><image href="https://example.com/image"/></svg>`), "svg", 0, 0},
		{"svg invalid XML", []byte(`<svg xmlns="http://www.w3.org/2000/svg"><g></svg>`), "", 0, 0},
		{"svg truncated", []byte(`<svg xmlns="http://www.w3.org/2000/svg">`), "", 0, 0},
		{"svg DTD", []byte(`<!DOCTYPE svg><svg xmlns="http://www.w3.org/2000/svg"/>`), "", 0, 0},
		{"svg external entity", []byte(`<!DOCTYPE svg [<!ENTITY ext SYSTEM "file:///etc/passwd">]><svg xmlns="http://www.w3.org/2000/svg">&ext;</svg>`), "", 0, 0},
		{"svg stylesheet", []byte(`<?xml-stylesheet href="https://example.com/style"?><svg xmlns="http://www.w3.org/2000/svg"/>`), "", 0, 0},
		{"svg wrong namespace", []byte(`<svg xmlns="https://example.com"/>`), "", 0, 0},
		{"svg extra root", []byte(`<svg xmlns="http://www.w3.org/2000/svg"/><svg xmlns="http://www.w3.org/2000/svg"/>`), "", 0, 0},
		{"svg duplicate attribute", []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="1" width="2"/>`), "", 0, 0},
		{"svg XML declaration inside root", []byte(`<svg xmlns="http://www.w3.org/2000/svg"><?xml version="1.0"?></svg>`), "", 0, 0},
		{"svg above byte limit", []byte(`<svg xmlns="http://www.w3.org/2000/svg">` + strings.Repeat(" ", MaxThumbnailSVG) + `</svg>`), "", 0, 0},
		{"html", []byte(`<html>error</html>`), "", 0, 0},
		{"empty", nil, "", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CheckThumbnail(tc.data)
			if tc.wantFormat == "" {
				if !errors.Is(err, ErrInvalidThumbnail) {
					t.Fatalf("want invalid thumbnail, got %+v, %v", got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Format != tc.wantFormat || got.Width != tc.wantWidth || got.Height != tc.wantHeight {
				t.Fatalf("got %+v, want %s %dx%d", got, tc.wantFormat, tc.wantWidth, tc.wantHeight)
			}
		})
	}
	if _, err := CheckThumbnail([]byte("BM\x00\x00\x00\x00")); !errors.Is(err, ErrUnsupportedThumbnail) {
		t.Fatalf("unknown image container: %v", err)
	}
}

func TestCheckThumbnailISOBaseMedia(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    []byte
		wantErr error
	}{
		{"truncated box header", []byte("\x00\x00\x00\x10fty"), ErrInvalidThumbnail},
		{"header without brand", []byte("\x00\x00\x00\x08ftyp"), ErrInvalidThumbnail},
		{"major brand without minor version", []byte("\x00\x00\x00\x0cftypavif"), ErrInvalidThumbnail},
		{"declared 24 bytes but only 12 present", []byte("\x00\x00\x00\x18ftypavif"), ErrInvalidThumbnail},
		{"declared box exceeds payload", []byte("\x00\x00\x00\x18ftypheic\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"declared box smaller than header", []byte("\x00\x00\x00\x04ftypavif\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"minor version outside declared box", []byte("\x00\x00\x00\x0cftypavif\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"ordinary AVIF", []byte("\x00\x00\x00\x10ftypavif\x00\x00\x00\x00"), ErrUnsupportedThumbnail},
		{"ordinary AVIF followed by another box", []byte("\x00\x00\x00\x10ftypavif\x00\x00\x00\x00\x00\x00\x00\x08free"), ErrUnsupportedThumbnail},
		{"ordinary size partial compatible brand", []byte("\x00\x00\x00\x12ftypavif\x00\x00\x00\x00mi"), ErrInvalidThumbnail},
		{"ordinary HEIF with compatible brands", []byte("\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic"), ErrUnsupportedThumbnail},
		{"size zero AVIF extends to EOF", []byte("\x00\x00\x00\x00ftypavif\x00\x00\x00\x00"), ErrUnsupportedThumbnail},
		{"size zero missing minor version", []byte("\x00\x00\x00\x00ftypavif"), ErrInvalidThumbnail},
		{"size zero partial compatible brand", []byte("\x00\x00\x00\x00ftypavif\x00\x00\x00\x00mi"), ErrInvalidThumbnail},
		{"truncated extended size", []byte("\x00\x00\x00\x01ftypavif"), ErrInvalidThumbnail},
		{"extended size smaller than header", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x0cavif\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"extended size exceeds payload", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x20avif\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"extended size missing minor version", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x14avif"), ErrInvalidThumbnail},
		{"extended size partial compatible brand", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x1aavif\x00\x00\x00\x00mi"), ErrInvalidThumbnail},
		{"extended size exceeds int64", []byte("\x00\x00\x00\x01ftyp\xff\xff\xff\xff\xff\xff\xff\xffavif\x00\x00\x00\x00"), ErrInvalidThumbnail},
		{"extended size AVIF", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x18avif\x00\x00\x00\x00"), ErrUnsupportedThumbnail},
		{"extended size HEIF with compatible brands", []byte("\x00\x00\x00\x01ftyp\x00\x00\x00\x00\x00\x00\x00\x20heic\x00\x00\x00\x00mif1heic"), ErrUnsupportedThumbnail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CheckThumbnail(tc.data)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CheckThumbnail(%d bytes) = %+v, %v; want %v", len(tc.data), got, err, tc.wantErr)
			}
			if tc.wantErr == ErrUnsupportedThumbnail && got != (Thumbnail{Format: "unknown"}) {
				t.Fatalf("unsupported thumbnail = %+v, want unknown format without dimensions", got)
			}
		})
	}
}
