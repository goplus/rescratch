package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"text/tabwriter"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

type event struct {
	HistoryID         int64      `json:"historyId"`
	VersionID         string     `json:"versionId"`
	PreviousVersionID string     `json:"previousVersionId,omitempty"`
	ObservedAt        time.Time  `json:"observedAt"`
	SourceModifiedAt  *time.Time `json:"sourceModifiedAt,omitempty"`
	Reason            string     `json:"reason"`
	ObservedComplete  bool       `json:"observedComplete"`
}
type historyPage struct {
	Items      []event `json:"items"`
	Limit      int     `json:"limit"`
	NextMarker string  `json:"nextMarker,omitempty"`
}

func fetchPage(ctx context.Context, client *http.Client, endpoint url.URL) (historyPage, error) {
	var page historyPage
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return page, err
	}
	req.Header.Set("Accept", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return page, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		var problem api.APIErrorResponse
		_ = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&problem)
		if problem.Code == "" {
			problem.Code = "HTTP_ERROR"
		}
		if problem.Message == "" {
			problem.Message = res.Status
		}
		if problem.RequestID != "" {
			problem.Message += " (requestId=" + problem.RequestID + ")"
		}
		exit := 1
		switch {
		case res.StatusCode == 400:
			exit = 2
		case problem.Code == "PROJECT_NOT_FOUND" || problem.Code == "VERSION_NOT_FOUND":
			exit = 3
		}
		return page, &cliError{exit, problem.Code, problem.Message}
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return page, err
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return page, fmt.Errorf("读取历史响应：%w", err)
	}
	if page.Items == nil || page.Limit < 1 || page.Limit > 200 || len(page.Items) > page.Limit {
		return page, fmt.Errorf("历史响应的 items 或 limit 无效")
	}
	return page, nil
}

func loadHistory(ctx context.Context, client *http.Client, endpoint *url.URL, date string, limit int, marker string, all bool) (historyPage, error) {
	result := historyPage{Items: []event{}, Limit: limit}
	query := url.Values{"limit": {strconv.Itoa(limit)}}
	if date != "" {
		query.Set("date", date)
	}
	seen := map[string]bool{marker: true}
	for {
		if marker != "" {
			query.Set("marker", marker)
		}
		endpoint.RawQuery = query.Encode()
		page, err := fetchPage(ctx, client, *endpoint)
		if err != nil {
			return historyPage{}, err
		}
		result.Items = append(result.Items, page.Items...)
		result.NextMarker = page.NextMarker
		if !all || page.NextMarker == "" {
			return result, nil
		}
		marker = page.NextMarker
		if seen[marker] {
			return historyPage{}, fmt.Errorf("服务返回了重复的分页游标")
		}
		seen[marker] = true
	}
}

func printHistory(out io.Writer, page historyPage, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(out).Encode(page)
	}
	if len(page.Items) == 0 {
		_, err := fmt.Fprintln(out, "没有版本切换记录")
		return err
	}
	table := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(table, "OBSERVED (UTC)\tHISTORY ID\tVERSION\tREASON\tCOMPLETE")
	for _, e := range page.Items {
		short := e.VersionID[:min(12, len(e.VersionID))]
		fmt.Fprintf(table, "%s\t%d\t%s\t%s\t%t\n", e.ObservedAt.UTC().Format(time.RFC3339Nano), e.HistoryID, short, e.Reason, e.ObservedComplete)
	}
	if err := table.Flush(); err != nil {
		return err
	}
	if page.NextMarker != "" {
		_, err := fmt.Fprintf(out, "下一页游标（--marker）：%s\n", page.NextMarker)
		return err
	}
	return nil
}
