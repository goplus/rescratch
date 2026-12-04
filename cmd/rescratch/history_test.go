package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLogTerminalAndCursorFailures(t *testing.T) {
	for _, tc := range []struct {
		body, want string
		fails      bool
	}{
		{`{"items":[{"historyId":7,"versionId":"123456789abcdef","observedAt":"2026-11-26T08:00:00+08:00","reason":"first_seen","observedComplete":true}],"limit":1,"nextMarker":"cursor"}`, "下一页游标（--marker）：cursor", false},
		{`{"items":[],"limit":1,"nextMarker":"cursor"}`, "重复的分页游标", true},
		{`{"limit":1}`, "items 或 limit 无效", true},
		{`not JSON`, "读取历史响应", true},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, tc.body) }))
		var out bytes.Buffer
		args := []string{"log", "100", "--api-url", server.URL}
		if tc.fails {
			args = append(args, "--date", "2026-11-26")
		}
		err := run(context.Background(), args, &out)
		server.Close()
		if tc.fails {
			if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
				t.Fatalf("unexpected result: %q %v", out.String(), err)
			}
		} else {
			for _, want := range []string{tc.want, "2026-11-26T00:00:00Z", "123456789abc", "first_seen"} {
				if err != nil || !strings.Contains(out.String(), want) {
					t.Fatalf("missing %s: %q %v", want, out.String(), err)
				}
			}
		}
	}
}

func TestCommandHelpAndInvalidUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"--help"}, {"cat", "--help"}, {"log", "-h"}} {
		var out bytes.Buffer
		if err := run(context.Background(), args, &out); err != nil || !strings.Contains(out.String(), "rescratch cat") {
			t.Fatalf("help %v: %v", args, err)
		}
	}
	for _, args := range [][]string{{"unknown"}, {"cat"}, {"log", "100", "--unknown"}, {"cat", "100", "--api-url", "file:///tmp"}, {"cat", "100", "--output="}} {
		var out bytes.Buffer
		err, ok := run(context.Background(), args, &out).(*cliError)
		if !ok || err.exit != 2 || out.Len() != 0 {
			t.Fatalf("arguments %v: %v", args, err)
		}
	}
}

func TestExitDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		err    error
		code   int
		prefix string
	}{
		{nil, 0, ""}, {fmt.Errorf("connection refused"), 1, "REQUEST_FAILED:"},
		{invalid("bad argument"), 2, "INVALID_ARGUMENT:"}, {&cliError{3, "VERSION_NOT_FOUND", "not found"}, 3, "VERSION_NOT_FOUND:"},
	} {
		var diag bytes.Buffer
		if code := reportError(&diag, tc.err); code != tc.code || !strings.HasPrefix(diag.String(), tc.prefix) || (code == 0 && diag.Len() != 0) {
			t.Fatalf("exit %d: %q", code, diag.String())
		}
	}
}

func TestLogDate(t *testing.T) {
	for _, all := range []bool{true, false} {
		t.Run(fmt.Sprintf("all=%t", all), func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				q := r.URL.Query()
				if r.URL.Path != "/api/v1/projects/100/versions" || q.Get("date") != "2026-12-02" {
					t.Errorf("unexpected request %s", r.URL)
				}
				p := historyPage{Limit: 50, Items: []event{{HistoryID: 3, VersionID: "aaa"}, {HistoryID: 2, VersionID: "bbb"}}, NextMarker: "a+b/c"}
				if !all {
					p.Limit = 2
				}
				if calls == 2 {
					if q.Get("marker") != "a+b/c" {
						t.Errorf("incorrect cursor %q", q.Get("marker"))
					}
					p.Items = []event{{HistoryID: 1, VersionID: "aaa"}}
					p.NextMarker = ""
				}
				if calls > 2 {
					t.Error("unexpected third request")
					http.Error(w, "unexpected request", 500)
					return
				}
				json.NewEncoder(w).Encode(p)
			}))
			defer server.Close()
			args := []string{"log", "100", "--api-url", server.URL, "--json", "--date", "2026-12-02"}
			if !all {
				args = append(args, "--limit", "2")
			}
			var out bytes.Buffer
			if err := run(context.Background(), args, &out); err != nil {
				t.Fatal(err)
			}
			var got historyPage
			if err := json.Unmarshal(out.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if all && (calls != 2 || len(got.Items) != 3 || got.Items[0].VersionID != got.Items[2].VersionID || got.Items[0].HistoryID == got.Items[2].HistoryID) {
				t.Fatalf("bad history: %+v", got)
			}
			if !all && (calls != 1 || got.NextMarker == "" || len(got.Items) != 2) {
				t.Fatalf("bad page: %+v", got)
			}
		})
	}
}

func TestLogErrorsAndEmptyDate(t *testing.T) {
	for _, tc := range []struct {
		status, exit int
		body         string
	}{
		{200, 0, `{"items":[],"limit":50}`},
		{404, 3, `{"code":"PROJECT_NOT_FOUND","message":"project not found"}`},
		{503, 1, `{"code":"SERVICE_UNAVAILABLE","message":"unavailable"}`},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); fmt.Fprint(w, tc.body) }))
		var out bytes.Buffer
		err := run(context.Background(), []string{"log", "100", "--date", "2026-12-01", "--api-url", server.URL}, &out)
		server.Close()
		if tc.exit == 0 {
			if err != nil || !strings.Contains(out.String(), "没有版本") {
				t.Fatalf("empty date: %q %v", out.String(), err)
			}
		} else if e, ok := err.(*cliError); !ok || e.exit != tc.exit || out.Len() != 0 {
			t.Fatalf("exit %d: %v", tc.exit, err)
		}
	}
	for _, args := range [][]string{{"log", "abc"}, {"log", "100", "--date", "2026-02-30"}, {"log", "100", "--limit", "201"}} {
		if err, ok := run(context.Background(), args, &bytes.Buffer{}).(*cliError); !ok || err.exit != 2 {
			t.Fatalf("expected argument error for %v", args)
		}
	}
}
