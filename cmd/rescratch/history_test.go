package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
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
	for _, args := range [][]string{nil, {"--help"}, {"cat", "--help"}, {"log", "-h"}, {"push", "-h"}, {"import", "--help"}, {"repo", "-h"}, {"repo", "cat", "-h"}} {
		var out, diag bytes.Buffer
		err := run(context.Background(), args, &out)
		if code := reportError(&diag, err); code != 0 || diag.Len() != 0 {
			t.Fatalf("help %v: exit=%d %s", args, code, diag.String())
		}
		for _, want := range []string{"rescratch cat", "RESCRATCH_STORAGE_TOKEN", "RESCRATCH_IMPORT_TOKEN", "--message", "--commit", "--repo", "--git-url"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("help %v missing %q", args, want)
			}
		}
	}
	for _, args := range [][]string{{"unknown"}, {"cat"}, {"log", "100", "--unknown"}, {"push", "--unknown"}, {"import", "--unknown"}, {"cat", "100", "--api-url", "file:///tmp"}, {"cat", "100", "--output="}, {"export", "100", "--max-unpacked-bytes", "0"}} {
		var out bytes.Buffer
		err, ok := run(context.Background(), args, &out).(*cliError)
		if !ok || err.exit != 2 || out.Len() != 0 {
			t.Fatalf("arguments %v: %v", args, err)
		}
	}
}

func TestRepositoryHTTPExitCodes(t *testing.T) {
	t.Setenv("RESCRATCH_STORAGE_TOKEN", "test-token")
	for _, tc := range []struct {
		status, exit int
		prefix       string
	}{
		{400, 2, "INVALID_ARGUMENT:"},
		{404, 3, "NOT_FOUND:"},
		{503, 1, "REQUEST_FAILED:"},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(s.Close)
			previous := http.DefaultClient
			http.DefaultClient = s.Client()
			t.Cleanup(func() { http.DefaultClient = previous })
			args := []string{"init", "--repo", "example", "--git-url", s.URL}
			var out, diag bytes.Buffer
			if code := reportError(&diag, run(t.Context(), args, &out)); code != tc.exit || !strings.HasPrefix(diag.String(), tc.prefix) ||
				!strings.Contains(diag.String(), fmt.Sprintf("HTTP %d", tc.status)) || out.Len() != 0 {
				t.Fatalf("HTTP %d produced exit %d, stdout=%q, stderr=%q", tc.status, code, out.String(), diag.String())
			}
		})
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
		{&cliError{4, "VERSION_INCOMPLETE", "incomplete"}, 4, "VERSION_INCOMPLETE:"},
	} {
		var diag bytes.Buffer
		if code := reportError(&diag, tc.err); code != tc.code || !strings.HasPrefix(diag.String(), tc.prefix) || (code == 0 && diag.Len() != 0) {
			t.Fatalf("exit %d: %q", code, diag.String())
		}
	}
}

func TestLogDate(t *testing.T) {
	for _, limit := range []int{200, 2} {
		all := limit == 200
		t.Run(fmt.Sprintf("all=%t", all), func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				q := r.URL.Query()
				if r.URL.Path != "/api/v1/projects/100/versions" || q.Get("date") != "2026-12-02" || q.Get("limit") != strconv.Itoa(limit) {
					t.Errorf("unexpected request %s", r.URL)
				}
				p := historyPage{Limit: limit, Items: make([]event, limit), NextMarker: "a+b/c"}
				for i := range p.Items {
					p.Items[i] = event{HistoryID: int64(201 - i), VersionID: "bbb"}
				}
				p.Items[0].VersionID = "aaa"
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
			if got.Limit != limit {
				t.Fatalf("reported limit %d, requested %d", got.Limit, limit)
			}
			if all && (calls != 2 || len(got.Items) != 201 || got.Items[0].VersionID != got.Items[200].VersionID || got.Items[0].HistoryID != 201 || got.Items[200].HistoryID != 1) {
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
