package scratch

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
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
		{"lossy webp", webpFile(vp8Chunk(320, 240)), "webp", 320, 240},
		{"lossless webp", webpFile(vp8lChunk(200, 150)), "webp", 200, 150},
		{"png too wide", pngBytes(t, 481, 10), "", 0, 0},
		{"png too tall", pngBytes(t, 10, 361), "", 0, 0},
		{"gif too wide", gifBytes(t, 481, 10), "", 0, 0},
		{"jpeg too tall", jpegBytes(t, 10, 361), "", 0, 0},
		{"truncated png", pngBytes(t, 10, 10)[:20], "", 0, 0},
		{"truncated gif", gifBytes(t, 10, 10)[:20], "", 0, 0},
		{"jpeg header without payload", []byte("\xff\xd8\xff\xe0\x00\x10JFIF"), "", 0, 0},
		{"webp canvas too wide", webpFile(vp8xChunk(481, 360)), "", 0, 0},
		{"webp canvas too tall", webpFile(vp8xChunk(480, 361)), "", 0, 0},
		{"webp chunk beyond payload", webpFile(vp8xChunk(10, 10))[:20], "", 0, 0},
		{"webp without dimensions", webpFile(webpChunk("ANIM", make([]byte, 6))), "", 0, 0},
		{"riff container that is not webp", append([]byte("RIFF\x10\x00\x00\x00WAVE"), make([]byte, 8)...), "", 0, 0},
		{"empty", nil, "", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CheckThumbnail(tc.data)
			if tc.wantFormat == "" {
				if err == nil {
					t.Fatalf("want rejection, got %+v", got)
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
}
