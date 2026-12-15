package postgres

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// webpThumbnail 只构造 VP8X 容器头，缩略图校验不读取像素内容。
func webpThumbnail(width, height int) []byte {
	body := make([]byte, 10)
	body[4] = byte((width - 1) & 0xff)
	body[5] = byte((width - 1) >> 8 & 0xff)
	body[6] = byte((width - 1) >> 16 & 0xff)
	body[7] = byte((height - 1) & 0xff)
	body[8] = byte((height - 1) >> 8 & 0xff)
	body[9] = byte((height - 1) >> 16 & 0xff)
	chunk := make([]byte, 8+len(body))
	copy(chunk, "VP8X")
	binary.LittleEndian.PutUint32(chunk[4:8], uint32(len(body)))
	copy(chunk[8:], body)
	file := make([]byte, 12+len(chunk))
	copy(file, "RIFF")
	binary.LittleEndian.PutUint32(file[4:8], uint32(4+len(chunk)))
	copy(file[8:], "WEBP")
	copy(file[12:], chunk)
	return file
}

func TestPublicationAcceptsThumbnailFormats(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	snapshots := NewSnapshots(db)
	objects, err := openLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	ctx := t.Context()
	service := NewCatalog(db, objects)
	p := sourcePublication()
	if _, err = snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	upload := func(data []byte) *archive.Object {
		t.Helper()
		ref := &archive.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
		if _, err := objects.Upload(ctx, p.RepoID, ref.SHA256, "", ref.Size, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	source := upload([]byte("{}"))
	p.Source.SHA256 = source.SHA256
	p.Snapshot.Files[0] = p.Source.File
	p.Thumbnail = upload(webpThumbnail(960, 720))
	receipt, created, err := service.Publish(ctx, "sync", "webp-thumbnail", sampleProject, p)
	if err != nil || !created {
		t.Fatalf("webp thumbnail: %+v %v", receipt, err)
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"svg-thumbnail", []byte("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"544\" height=\"404\"/>")},
		{"unknown-thumbnail", []byte("BM\x00\x00\x00\x00")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accepted := sourcePublication()
			accepted.Source.SHA256 = source.SHA256
			accepted.Snapshot.Files[0] = accepted.Source.File
			accepted.Snapshot.ExpectedHead = receipt.CommitID
			accepted.Thumbnail = upload(tc.data)
			next, _, err := service.Publish(ctx, "sync", tc.name, sampleProject, accepted)
			if err != nil {
				t.Fatalf("%s thumbnail: %v", tc.name, err)
			}
			receipt = next
		})
	}
	oversized := sourcePublication()
	oversized.Source.SHA256 = source.SHA256
	oversized.Snapshot.Files[0] = oversized.Source.File
	oversized.Snapshot.ExpectedHead = receipt.CommitID
	oversized.Thumbnail = upload(webpThumbnail(4097, 1))
	if _, _, err = service.Publish(ctx, "sync", "webp-thumbnail-oversized", sampleProject, oversized); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("oversized webp thumbnail: %v", err)
	}
}
