package collect

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/archive"
)

type uploadControl interface {
	PrepareUpload(context.Context, string, []api.UploadIntent) ([]api.UploadGrant, error)
	CompleteUpload(context.Context, string, []api.UploadConfirmation) ([]api.UploadGrant, error)
}

func (c Collector) putFile(ctx context.Context, repo, name string, obj Object, md5 string, data []byte) error {
	if c.directMin <= 0 || obj.Size < c.directMin {
		return c.Archive.Put(ctx, repo, obj, md5, data)
	}
	backend := c.Archive
	if m, ok := backend.(measuredArchive); ok {
		backend = m.Archive
	}
	control, ok := backend.(uploadControl)
	if !ok {
		return c.Archive.Put(ctx, repo, obj, md5, data)
	}
	if md5 != "" {
		defer archiveTimer(ctx, "asset_put")()
	}
	ctx, end := measure(ctx, "uploading")
	defer end()
	kind := "source"
	if md5 != "" {
		kind = "asset"
	}
	intent := api.UploadIntent{Member: name, Kind: kind, SHA256: obj.SHA256, MD5: md5, Size: obj.Size}
	stop := archiveTimer(ctx, "direct_prepare")
	grants, err := control.PrepareUpload(ctx, repo, []api.UploadIntent{intent})
	stop()
	if err != nil {
		return err
	}
	if len(grants) != 1 {
		return api.ErrUnavailable
	}
	grant := grants[0]
	switch grant.State {
	case "ready":
		return nil
	case "proxy":
		return backend.Put(ctx, repo, obj, md5, data)
	case "upload":
		if grant.ID == "" || grant.Token == "" || grant.Key == "" {
			return api.ErrUnavailable
		}
	case "rejected":
		return errors.New("upload rejected")
	default:
		return api.ErrUnavailable
	}
	// Even an interrupted response can mean the object is already stored.
	// Confirm by ID before returning a transient error. Never proxy on ambiguity.
	stop = archiveTimer(ctx, "direct_upload")
	uploadErr := uploadForm(ctx, directClient, grant, data)
	stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for attempt := 0; attempt < 2; attempt++ {
		stop = archiveTimer(ctx, "direct_confirm")
		results, e := control.CompleteUpload(ctx, repo, []api.UploadConfirmation{{ID: grant.ID}})
		stop()
		if e == nil && len(results) == 1 {
			if results[0].State == "ready" && results[0].ID == grant.ID {
				return nil
			}
			if results[0].State == "rejected" {
				return errors.New("upload verification rejected")
			}
		}
		if uploadErr != nil || ctx.Err() != nil || attempt == 1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return api.ErrUnavailable
}

// Use a separate client: neither publisher credentials nor redirects are
// permitted on the storage data path.
var directClient = &http.Client{Transport: ArchiveTransport{}, Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func uploadForm(ctx context.Context, client *http.Client, g api.UploadGrant, data []byte) error {
	u, err := url.Parse(g.Endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return api.ErrUnavailable
	}
	// Frame the body without making another copy of the file.
	var frame bytes.Buffer
	form := multipart.NewWriter(&frame)
	if form.WriteField("token", g.Token) != nil || form.WriteField("key", g.Key) != nil {
		return api.ErrUnavailable
	}
	if _, err = form.CreateFormFile("file", "object"); err != nil {
		return api.ErrUnavailable
	}
	offset := frame.Len()
	if form.Close() != nil {
		return api.ErrUnavailable
	}
	raw := frame.Bytes()
	body := io.MultiReader(bytes.NewReader(raw[:offset]), bytes.NewReader(data), bytes.NewReader(raw[offset:]))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.Endpoint, body)
	if err != nil {
		return api.ErrUnavailable
	}
	req.ContentLength = int64(len(raw) + len(data))
	req.Header.Set("Content-Type", form.FormDataContentType())
	resp, err := client.Do(req)
	if err != nil {
		return api.ErrUnavailable
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != 614 {
		return api.ErrUnavailable
	}
	return nil
}

// Release the source budget before enqueueing assets, even with one slot.
func (c Collector) sourceBudget(ctx context.Context) (func(), error) {
	if c.directMin <= 0 {
		return func() {}, nil
	}
	if err := takeAssetSlot(ctx, c.bodySlots, "asset_buffer_wait"); err != nil {
		return nil, err
	}
	if c.bodyBytes != nil {
		if err := c.bodyBytes.Acquire(ctx, c.Scratch.MaxBytes); err != nil {
			releaseAssetSlot(c.bodySlots)
			return nil, err
		}
	}
	return sync.OnceFunc(func() {
		if c.bodyBytes != nil {
			c.bodyBytes.Release(c.Scratch.MaxBytes)
		}
		releaseAssetSlot(c.bodySlots)
	}), nil
}
