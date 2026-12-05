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

type event = api.VersionHistoryItemResponse
type historyPage = api.ListProjectVersionsResponse

const maxHistoryPageSize = 200

func fetchPage(ctx context.Context, client *http.Client, endpoint url.URL) (historyPage, error) {
	var page historyPage
	stream, err := openJSON(ctx, client, &endpoint)
	if err != nil {
		return page, err
	}
	defer stream.Close()
	body, err := io.ReadAll(stream)
	if err != nil {
		return page, err
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return page, fmt.Errorf("读取历史响应：%w", err)
	}
	if page.Items == nil || page.Limit < 1 || page.Limit > maxHistoryPageSize || len(page.Items) > page.Limit {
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
		complete := "-"
		if e.ObservedComplete != nil {
			complete = fmt.Sprint(*e.ObservedComplete)
		}
		fmt.Fprintf(table, "%s\t%d\t%s\t%s\t%s\n", e.ObservedAt.UTC().Format(time.RFC3339Nano), e.HistoryID, short, e.Reason, complete)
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
