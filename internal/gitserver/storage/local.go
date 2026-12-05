package storage

import (
	"context"
	"io"
	"os"
	"path"
	"path/filepath"

	"github.com/google/uuid"
)

type localBackend struct {
	root *os.Root
}

func OpenLocalObjects(snapshots *Snapshots, dir string) (*Objects, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Objects{snapshots: snapshots, backend: &localBackend{root: root}}, nil
}

func (b *localBackend) close() error { return b.root.Close() }

func (b *localBackend) stage() (*os.File, func(), error) {
	name := ".upload-" + uuid.NewString()
	file, err := b.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, nil, err
	}
	return file, func() { _ = b.root.Remove(name) }, nil
}

func (b *localBackend) put(_ context.Context, key, stagedFile string) error {
	if err := b.root.MkdirAll(path.Dir(key), 0700); err != nil {
		return err
	}
	return b.root.Rename(filepath.Base(stagedFile), key)
}

func (b *localBackend) check(ctx context.Context, key string, size int64) error {
	file, err := b.open(ctx, key, size)
	if err != nil {
		return err
	}
	return file.Close()
}

func (b *localBackend) open(_ context.Context, key string, size int64) (io.ReadCloser, error) {
	file, err := b.root.Open(key)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, ErrUnavailable
	}
	if info.Size() != size {
		file.Close()
		return nil, errObjectSize
	}
	return file, nil
}
