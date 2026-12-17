package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

var jsonClient = &http.Client{Timeout: 15 * time.Second}

// openJSON returns the successful response body for the caller to read and close.
func openJSON(ctx context.Context, client *http.Client, endpoint *url.URL) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		defer res.Body.Close()
		return nil, responseError(res)
	}
	return res.Body, nil
}

func responseError(res *http.Response) error {
	var problem api.APIErrorResponse
	_ = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&problem)
	if problem.Code == "" {
		problem.Code = "HTTP_ERROR"
	}
	if problem.Message == "" {
		problem.Message = res.Status
	}
	if problem.Code == "INVALID_REVISION" {
		problem.Message += "；查询整天的记录请用 log --date，按时刻选择请使用完整 RFC3339 时间"
	}
	if problem.RequestID != "" {
		problem.Message += " (requestId=" + problem.RequestID + ")"
	}
	exit := 1
	switch {
	case res.StatusCode == http.StatusConflict && problem.Code == "VERSION_INCOMPLETE":
		exit = 4
		problem.Message += "；可用 --format zip --allow-incomplete 导出 ZIP 并保留缺件清单"
	case res.StatusCode == 400 || problem.Code == "AMBIGUOUS_VERSION_PREFIX":
		exit = 2
	case problem.Code == "PROJECT_NOT_FOUND" || problem.Code == "VERSION_NOT_FOUND":
		exit = 3
	}
	return &cliError{exit, problem.Code, problem.Message}
}
