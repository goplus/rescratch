package collect

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"

	api "github.com/goplus/rescratch/api/archive"
)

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
	upload := http.Client{Timeout: client.Timeout, Transport: ArchiveTransport{Base: client.Transport}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := upload.Do(req)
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
