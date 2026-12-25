package executor

import (
	"errors"
	"net/url"
	"strings"

	historyapi "github.com/goplus/rescratch/api/history"
)

// ServiceURL validates a private HTTP origin before a caller sends a token.
func ServiceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid private service URL")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return nil, errors.New("a private service requires HTTP or HTTPS")
	}
	return u, nil
}

func validHistoryToken(token string) bool {
	return len(token) >= 16 && len(token) <= 4096 && !strings.ContainsAny(token, " \t\r\n")
}

func ValidHistoryToken(token string) bool { return validHistoryToken(token) }

// 以下类型别名保留原有 Executor 契约名称，结构定义已下沉到 api/history。
type CollectionControlEventResponse = historyapi.CollectionControlEventResponse
type CollectionRunSummaryResponse = historyapi.CollectionRunSummaryResponse
type MissingAsset = historyapi.MissingAsset
type CollectionRunItemResponse = historyapi.CollectionRunItemResponse
type RelatedCollectionReport = historyapi.RelatedCollectionReport
type AuthorCollectionReport = historyapi.AuthorCollectionReport
type CommentCollectionReport = historyapi.CommentCollectionReport
type CommentPageCounts = historyapi.CommentPageCounts
type CommentCollectionFailure = historyapi.CommentCollectionFailure
type RunRequestStatsItemResponse = historyapi.RunRequestStatsItemResponse
type RequestStatsReport[Items any] = historyapi.RequestStatsReport[Items]
type ReportCursor = historyapi.ReportCursor
type ReportPage[T any] = historyapi.ReportPage[T]
type CollectionResultCounts = historyapi.CollectionResultCounts
type FinishedCollectionResult = historyapi.FinishedCollectionResult
type CollectionResultsResponse = historyapi.CollectionResultsResponse
