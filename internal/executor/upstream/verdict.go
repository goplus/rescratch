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
	// 请求失败或读取正文中断，独立于已经收到的状态码。
	networkFailure bool
}

func (r Result) OK() bool {
	return r.Status == http.StatusOK && !r.networkFailure && r.Verdict == VerdictOK
}

func (r Result) errorCode() string {
	switch {
	case r.networkFailure:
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
	// HTTP 客户端也接受前导零；沿用按十进制状态码首位 5 重试的规则。
	status := r.Status
	for status >= 10 {
		status /= 10
	}
	if r.networkFailure || (r.Verdict == VerdictOK && status == 5) {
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
