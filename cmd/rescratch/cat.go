package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

// resolveVersion pins a moving revision before any bytes are downloaded.
func resolveVersion(ctx context.Context, project *url.URL, id int64, rev string) (api.ResolveRevisionResponse, error) {
	var version api.ResolveRevisionResponse
	endpoint := project.JoinPath("resolve")
	if rev != "" {
		endpoint.RawQuery = url.Values{"rev": {rev}}.Encode()
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return version, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return version, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return version, responseError(res)
	}
	if err := json.NewDecoder(res.Body).Decode(&version); err != nil {
		return version, err
	}
	hash, err := hex.DecodeString(version.VersionID)
	if err != nil || len(hash) != sha256.Size || strings.ToLower(version.VersionID) != version.VersionID || version.ProjectID != id || version.HistoryID <= 0 {
		return version, fmt.Errorf("版本解析响应缺少有效的作品、历史记录或完整 SHA-256")
	}
	return version, nil
}

func cat(ctx context.Context, project *url.URL, id int64, rev, output string, asJSON bool, maxBytes int64, out io.Writer) error {
	version, err := resolveVersion(ctx, project, id, rev)
	if err != nil {
		return err
	}
	endpoint := project.JoinPath("versions", version.VersionID, "raw")
	tmp, err := stageOutput(output)
	if err != nil {
		return err
	}
	defer tmp.discard()
	sum := sha256.New()
	size, err := downloadTo(ctx, endpoint, "application/octet-stream", io.MultiWriter(tmp, sum), maxBytes, downloadIdle)
	if err != nil {
		return err
	}
	if hex.EncodeToString(sum.Sum(nil)) != version.VersionID {
		return fmt.Errorf("源码 SHA-256 与所选版本不一致")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if output == "" {
		if _, err := tmp.Seek(0, io.SeekStart); err != nil {
			return err
		}
		_, err = io.Copy(out, tmp)
		return err
	}
	if err := tmp.publish(output); err != nil {
		return err
	}
	if asJSON {
		return json.NewEncoder(out).Encode(struct {
			api.ResolveRevisionResponse
			Path     string `json:"path"`
			ByteSize int64  `json:"byteSize"`
		}{version, output, size})
	}
	return nil
}
