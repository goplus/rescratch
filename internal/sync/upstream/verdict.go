package upstream

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

type Verdict string

const (
	VerdictOK              Verdict = ""
	VerdictHashMismatch    Verdict = "ASSET_HASH_MISMATCH"
	VerdictInvalidFormat   Verdict = "INVALID_THUMBNAIL"
	VerdictInvalidMetadata Verdict = "INVALID_METADATA"
	VerdictEmpty           Verdict = "EMPTY_PROJECT_FILE"
	VerdictTooLarge        Verdict = "UPSTREAM_RESPONSE_TOO_LARGE"
)

type Result struct {
	Body    []byte
	Status  int
	Verdict Verdict
	// 收到响应头后，读取正文仍可能断流。
	readFailed bool
}

func (r Result) OK() bool {
	return r.Status == http.StatusOK && !r.readFailed && r.Verdict == VerdictOK
}

func (r Result) errorCode() string {
	switch {
	case r.Status == 0 || r.readFailed:
		return "UPSTREAM_NETWORK_ERROR"
	case r.Verdict != VerdictOK:
		return string(r.Verdict)
	case r.Status != http.StatusOK:
		return fmt.Sprintf("UPSTREAM_HTTP_%d", r.Status)
	default:
		return ""
	}
}

func (r Result) TransientFailure() *Failure {
	if r.Status == 0 || r.readFailed || (r.Verdict == VerdictOK && r.Status >= 500 && r.Status < 600) {
		return &Failure{Code: r.errorCode()}
	}
	return nil
}

type Endpoints struct {
	Metadata, Project, Asset, Backup, Thumbnail string
	ProjectHost                                 string
}

// ForFixture 接受已验证的本机 HTTPS 地址。
func (e Endpoints) ForFixture(base string) Endpoints {
	base = strings.TrimRight(base, "/")
	u, err := url.Parse(base)
	if err != nil {
		return Endpoints{}
	}
	return Endpoints{Metadata: base + "/metadata", Project: base + "/project", Asset: base + "/asset", Backup: base + "/backup", Thumbnail: base + "/thumbnail", ProjectHost: u.Hostname()}
}
