package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

const downloadIdle = 30 * time.Second

type progressReader struct {
	io.Reader
	timer *time.Timer
	idle  time.Duration
}

func (r progressReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.timer.Reset(r.idle)
	}
	return n, err
}

func downloadTo(parent context.Context, endpoint *url.URL, accept string, dst io.Writer, limit int64, idle time.Duration) (int64, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", accept)
	timer := time.AfterFunc(idle, func() { cancel(fmt.Errorf("下载超过 %s 没有进展", idle)) })
	defer timer.Stop()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, responseError(res)
	}
	tooLarge := fmt.Errorf("下载超过 --max-bytes 限制（%d 字节）", limit)
	if res.ContentLength > limit {
		return 0, tooLarge
	}
	body := progressReader{res.Body, timer, idle}
	n, err := io.Copy(dst, io.LimitReader(body, limit))
	if err != nil {
		return n, err
	}
	if n == limit {
		var extra [1]byte
		if count, err := io.ReadFull(body, extra[:]); count != 0 {
			return n, tooLarge
		} else if err != io.EOF {
			return n, err
		}
	}
	return n, ctx.Err()
}

// The directory keeps partial data private while allowing the final file to inherit the caller's umask.
type stagedFile struct {
	*os.File
	dir string
}

func stageOutput(target string) (*stagedFile, error) {
	parent := ""
	mode := os.FileMode(0600)
	if target != "" {
		parent = filepath.Dir(target)
		mode = 0666
	}
	dir, err := os.MkdirTemp(parent, ".rescratch-*")
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "download"), os.O_CREATE|os.O_EXCL|os.O_RDWR, mode)
	if err != nil {
		os.Remove(dir)
		return nil, err
	}
	return &stagedFile{f, dir}, nil
}

func (s *stagedFile) discard() {
	s.Close()
	os.Remove(s.Name())
	os.Remove(s.dir)
}

func (s *stagedFile) publish(target string) error {
	info, err := os.Lstat(target)
	if err == nil && info.Mode().IsRegular() {
		if err := s.Chmod(info.Mode().Perm()); err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := s.Close(); err != nil {
		return err
	}
	return os.Rename(s.Name(), target)
}
