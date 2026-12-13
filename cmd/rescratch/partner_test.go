package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

const management = "/internal/v1/admin/partners/"

func partnerRequest(t *testing.T, h http.Handler, auth, method, path, body string, want int) []byte {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+auth)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("%s %s: got %d want %d", method, path, w.Code, want)
	}
	return w.Body.Bytes()
}

type issuedToken struct{ TokenID, Token string }

func issue(t *testing.T, h http.Handler, id string) issuedToken {
	t.Helper()
	body := fmt.Sprintf(`{"expiresAt":%q}`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	var result issuedToken
	if err := json.Unmarshal(partnerRequest(t, h, "admin", "POST", management+id+"/tokens", body, 201), &result); err != nil || result.Token == "" || result.TokenID == "" {
		t.Fatal("missing credential")
	}
	return result
}

func TestPartnerRepository(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots := storage.NewSnapshots(db)
	objects := storage.NewObjects(snapshots, backend)
	defer objects.Close()
	newHandler := func(public bool) http.Handler {
		h, err := archivehttp.NewHandlerWithPartners(storage.NewCatalog(db, objects), objects, "sync", "import", "reader", []string{"owned"}, snapshots, "admin", public, public)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	manager := newHandler(false)
	api := newHandler(true)
	server := httptest.NewServer(api)
	defer server.Close()
	t.Setenv("RESCRATCH_GIT_URL", server.URL)
	t.Setenv("RESCRATCH_STORAGE_TOKEN", "sync")
	t.Setenv("RESCRATCH_READ_TOKEN", "reader")
	call := func(token string, want string, args ...string) string {
		t.Helper()
		t.Setenv("RESCRATCH_PARTNER_TOKEN", token)
		var out bytes.Buffer
		err := run(t.Context(), args, &out)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Fatalf("%v: %v want %s", args, err, want)
		}
		return strings.TrimSpace(out.String())
	}
	partnerRequest(t, manager, "admin", "PUT", management+"a", "", 201)
	partnerRequest(t, manager, "admin", "PUT", management+"a", "", 409)
	partnerRequest(t, manager, "admin", "GET", management+"missing", "", 404)
	partnerRequest(t, manager, "admin", "PUT", management+"bad.id", "", 400)
	a := issue(t, manager, "a")
	call(a.Token, "", "repo", "create", "owned")
	ownerDir := t.TempDir()
	t.Chdir(ownerDir)
	call(a.Token, "", "init", "--repo", "owned")
	put := func(s string) {
		if err := os.WriteFile("hello.txt", []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	put("one")
	first := call(a.Token, "", "push", "-m", "one")
	partnerRequest(t, manager, "admin", "PUT", management+"b", "", 201)
	b := issue(t, manager, "b")
	partnerRequest(t, manager, "admin", "DELETE", management+"b/tokens/"+a.TokenID, "", 404)
	partnerRequest(t, manager, "admin", "DELETE", management+"b/tokens/bad", "", 400)
	call(a.Token, "", "pull")
	call(b.Token, "409", "repo", "create", "owned")
	call(b.Token, "403", "repo", "create", "scratch-12")
	call(b.Token, "", "repo", "create", "another")
	partnerRequest(t, manager, "admin", "POST", management+"a/tokens", `{"expiresAt":"2001-01-01T00:00:00Z"}`, 400)
	expired := issue(t, manager, "b")
	if _, err := db.Exec("UPDATE mirror.partner_tokens SET expires_at=now() WHERE token_id=$1", expired.TokenID); err != nil {
		t.Fatal(err)
	}
	call(expired.Token, "401", "repo", "create", "expired")
	readerDir := t.TempDir()
	t.Chdir(readerDir)
	call(b.Token, "", "init", "--repo", "owned")
	check := func(want string) {
		t.Helper()
		data, err := os.ReadFile("hello.txt")
		if err != nil || string(data) != want {
			t.Fatalf("file=%q %v", data, err)
		}
	}
	check("one")
	put("foreign")
	call(b.Token, "403", "push", "-m", "foreign")
	put("one")
	for _, suffix := range []string{"operations/op", "objects/" + strings.Repeat("0", 64)} {
		partnerRequest(t, api, b.Token, "PUT", "/internal/v1/partner/repos/owned/"+suffix, "", 403)
		partnerRequest(t, api, "sync", "PUT", "/internal/v1/repos/owned/"+suffix, "", 403)
	}
	partnerRequest(t, manager, b.Token, "GET", management+"a", "", 401)
	partnerRequest(t, api, b.Token, "PUT", "/internal/v1/catalog/projects/12/publications/no", "", 401)
	race := func(token string) int {
		req := httptest.NewRequest("PUT", "/internal/v1/partner/repos/race", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)
		return w.Code
	}
	codes := make(chan int, 2)
	for _, token := range []string{a.Token, b.Token} {
		go func() { codes <- race(token) }()
	}
	if x, y := <-codes, <-codes; !(x == 201 && y == 409 || x == 409 && y == 201) {
		t.Fatalf("concurrent create %d %d", x, y)
	}

	t.Chdir(ownerDir)
	next := issue(t, manager, "a")
	partnerRequest(t, manager, "admin", "DELETE", management+"a/tokens/"+a.TokenID, "", 204)
	call(a.Token, "401", "pull")
	put("two")
	second := call(next.Token, "", "push", "-m", "two")
	if first == second {
		t.Fatal("head did not advance")
	}
	t.Run("public browser", func(t *testing.T) {
		const root = "/internal/v1/partner/public/repos"
		get := func(path string, status int) string {
			t.Helper()
			w := httptest.NewRecorder()
			api.ServeHTTP(w, httptest.NewRequest("GET", root+path, nil))
			if w.Code != status {
				t.Fatalf("%s: got %d want %d", path, w.Code, status)
			}
			return w.Body.String()
		}
		off := httptest.NewRecorder()
		manager.ServeHTTP(off, httptest.NewRequest("GET", root, nil))
		if off.Code == 200 {
			t.Fatal("public listing enabled in managed mode")
		}
		var visitor issuedToken
		if err := json.Unmarshal(partnerRequest(t, api, "", "POST", "/internal/v1/partner/apps", `{"name":"visitor"}`, 201), &visitor); err != nil {
			t.Fatal(err)
		}
		const path = "/internal/v1/partner/repos/owned/"
		partnerRequest(t, manager, visitor.Token, "GET", path+"refs/heads/main", "", 401)
		get("/owned/history", 404)
		get("/owned/commits/"+first+"/files", 404)
		if strings.Contains(get("?q=owned", 200), `"repoId":"owned"`) {
			t.Fatal("managed repository was listed")
		}
		for _, suffix := range []string{"refs/heads/main", "commits/" + first + "/files", "commits/" + first + "/file?path=hello.txt"} {
			partnerRequest(t, api, visitor.Token, "GET", path+suffix, "", 404)
		}
		if _, err := db.Exec(`UPDATE mirror.repositories SET is_public=true WHERE repo_id='owned'`); err != nil {
			t.Fatal(err)
		}
		partnerRequest(t, api, visitor.Token, "GET", path+"refs/heads/main", "", 200)
		partnerRequest(t, api, visitor.Token, "GET", path+"commits/"+first+"/files", "", 200)
		var other struct{ AppID, RecoveryKey string }
		if err := json.Unmarshal(partnerRequest(t, api, "", "POST", "/internal/v1/partner/apps", `{"name":"other"}`, 201), &other); err != nil {
			t.Fatal(err)
		}
		otherRoot := "/internal/v1/partner/apps/" + other.AppID + "/repos/owned"
		partnerRequest(t, api, other.RecoveryKey, "GET", otherRoot+"/history", "", 404)
		partnerRequest(t, api, other.RecoveryKey, "GET", otherRoot+"/commits/"+first+"/files", "", 404)
		var list struct {
			Items []struct {
				RepoID, Head string
				FileCount    int
			}
			Next string
		}
		if json.Unmarshal([]byte(get("?q=OWN", 200)), &list) != nil || len(list.Items) != 1 || list.Items[0].Head != second || list.Items[0].FileCount != 1 {
			t.Fatal("incorrect head summary")
		}
		var history struct {
			Head  string
			Items []struct{ CommitID, Parent, Message string }
		}
		if json.Unmarshal([]byte(get("/owned/history", 200)), &history) != nil || history.Head != second || len(history.Items) != 2 || history.Items[0].Parent != first || history.Items[1].Message != "one" {
			t.Fatal("wrong history")
		}
		if strings.Contains(get("/owned/history?start="+first, 200), `"commitId":"`+second+`"`) {
			t.Fatal("pagination repeated newer commit")
		}
		for id, value := range map[string]string{first: "one", second: "two"} {
			prefix := "/owned/commits/" + id
			if !strings.Contains(get(prefix+"/files", 200), "hello.txt") || get(prefix+"/file?path=hello.txt", 200) != value {
				t.Fatal("snapshot did not match selected commit")
			}
		}
		get("/owned/history?start=missing", 404)
		get("/owned/commits/missing/files", 404)
		get("/owned/history?start=bad.id", 400)
		if _, err := db.Exec(`INSERT INTO mirror.repositories(repo_id) VALUES('private');
 INSERT INTO mirror.repositories(repo_id,owner_id,is_public) SELECT 'page-'||n,'a',true FROM generate_series(1,51) n`); err != nil {
			t.Fatal(err)
		}
		get("/private/history", 404)
		partnerRequest(t, api, visitor.Token, "GET", "/internal/v1/partner/repos/private/refs/heads/main", "", 404)
		if strings.Contains(get("?q=private", 200), "private") {
			t.Fatal("listed internal repo")
		}
		if json.Unmarshal([]byte(get("?q=page-", 200)), &list) != nil || len(list.Items) != 50 || list.Next != list.Items[49].RepoID {
			t.Fatal("invalid cursor")
		}
		cursor := list.Next
		if json.Unmarshal([]byte(get("?q=page-&after="+cursor, 200)), &list) != nil || len(list.Items) != 1 || list.Next != "" || list.Items[0].RepoID == cursor {
			t.Fatal("invalid last page")
		}
	})
	t.Chdir(readerDir)
	call(b.Token, "", "pull")
	check("two")
	if call(b.Token, "", "repo", "cat", "hello.txt", "--commit", first) != "one" {
		t.Fatal("old version changed")
	}
	status := partnerRequest(t, manager, "admin", "GET", management+"a", "", 200)
	if bytes.Contains(status, []byte(next.Token)) || !bytes.Contains(status, []byte("revokedAt")) {
		t.Fatal("invalid status response")
	}
	partnerRequest(t, manager, "admin", "DELETE", management+"a", "", 204)
	call(next.Token, "401", "pull")
	partnerRequest(t, manager, "admin", "POST", management+"a/tokens", `{"expiresAt":"2099-01-01T00:00:00Z"}`, 404)
	call(b.Token, "", "pull")
	t.Log("A 建仓并推送两版，B 拉取与回读成功，跨站写入被拒绝，跨实例轮换和停用生效")
}

func checkPartnerImport(t *testing.T, h http.Handler, id, version, content string) {
	t.Helper()
	const apps = "/internal/v1/partner/apps"
	var p struct{ AppID, Token, RecoveryKey string }
	if json.Unmarshal(partnerRequest(t, h, "", "POST", apps, `{"name":"import demo"}`, 201), &p) != nil {
		t.Fatal("missing app")
	}
	usage := func() int64 {
		var data struct{ UsedBytes int64 }
		if json.Unmarshal(partnerRequest(t, h, p.RecoveryKey, "GET", apps+"/"+p.AppID, "", 200), &data) != nil {
			t.Fatal("missing usage")
		}
		return data.UsedBytes
	}
	t.Setenv("RESCRATCH_PARTNER_TOKEN", p.Token)
	runImport := func(key string) archiveapi.ImportResult {
		t.Helper()
		var out bytes.Buffer
		var result archiveapi.ImportResult
		if err := run(t.Context(), []string{"repo", "import", id, "--request-id", key, "--version", version}, &out); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	type response struct {
		status int
		body   string
	}
	responses := make(chan response, 2)
	for range 2 {
		go func() {
			req := httptest.NewRequest("PUT", "/internal/v1/partner/imports/race", strings.NewReader(`{"projectId":`+id+`}`))
			req.Header.Set("Authorization", "Bearer "+p.Token)
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			responses <- response{w.Code, w.Body.String()}
		}()
	}
	if x, y := <-responses, <-responses; x.body != y.body || !(x.status == 201 && y.status == 200 || y.status == 201 && x.status == 200) {
		t.Fatalf("import race: %+v %+v", x, y)
	}
	used := usage()
	first := runImport("first")
	if first != runImport("first") || first.RepoID == runImport("second").RepoID || first.SourceVersion != version {
		t.Fatal("incorrect import replay")
	}
	if used <= 0 || usage() != used {
		t.Fatal("identical imports must count once")
	}
	partnerRequest(t, h, p.Token, "PUT", "/internal/v1/partner/imports/first", `{"projectId":1}`, 409)
	t.Chdir(t.TempDir())
	if err := run(t.Context(), []string{"init", "--repo", first.RepoID}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile("project.json"); err != nil || string(b) != content {
		t.Fatal("imported source differs", err)
	}
	if err := os.WriteFile("project.json", []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"push", "-m", "change copy"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	t.Log("导入副本可推送，同一请求返回原回执，独立导入创建不同仓库")
}

func TestAnonymousApp(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots := storage.NewSnapshots(db)
	objects := storage.NewObjects(snapshots, backend)
	defer objects.Close()
	h, err := archivehttp.NewHandlerWithPartners(storage.NewCatalog(db, objects), objects, "sync", "import", "reader", nil, snapshots, "", true, false)
	if err != nil {
		t.Fatal(err)
	}
	const apps = "/internal/v1/partner/apps"
	const repos = "/internal/v1/partner/repos/"
	partnerRequest(t, h, "", "POST", apps, `{"name":" "}`, 400)
	partnerRequest(t, h, "", "POST", apps, `{"name":"demo","appId":"chosen"}`, 400)
	var a struct{ AppID, Token, TokenID, RecoveryKey string }
	if json.Unmarshal(partnerRequest(t, h, "", "POST", apps, `{"name":"测试网站"}`, 201), &a) != nil || a.Token == a.RecoveryKey || a.AppID == "" {
		t.Fatal("missing credentials")
	}
	app := apps + "/" + a.AppID
	partnerRequest(t, h, "", "GET", app, "", 401)
	partnerRequest(t, h, "", "PUT", repos+"anonymous", "", 401)
	partnerRequest(t, h, a.Token, "PUT", repos+"bad.id", "", 400)
	partnerRequest(t, h, a.Token, "PUT", repos+"body", `{}`, 400)
	partnerRequest(t, h, a.Token, "PUT", "/internal/v1/partner/imports/id", `{"projectId":42,"versionId":"short"}`, 400)
	partnerRequest(t, h, a.Token, "PUT", "/internal/v1/partner/imports/id", `{"projectId":42}`, 404)
	partnerRequest(t, h, a.Token, "GET", app, "", 401)
	partnerRequest(t, h, a.RecoveryKey, "PUT", repos+"wrong-key", "", 401)
	partnerRequest(t, h, a.Token, "PUT", repos+"my-app", "", 201)
	const publicRoot = "/internal/v1/partner/public/repos"
	partnerRequest(t, h, "", "GET", publicRoot, "", 404)
	browse, err := archivehttp.NewHandlerWithPartners(storage.NewCatalog(db, objects), objects, "sync", "import", "reader", nil, snapshots, "", false, true)
	if err != nil {
		t.Fatal(err)
	}
	partnerRequest(t, browse, "", "POST", apps, `{"name":"disabled"}`, 404)
	partnerRequest(t, browse, "", "GET", publicRoot+"/my-app/history", "", 200)
	if _, err := db.Exec(`UPDATE mirror.repositories SET is_public=false WHERE repo_id='my-app'`); err != nil {
		t.Fatal(err)
	}
	partnerRequest(t, browse, "", "GET", publicRoot+"/my-app/history", "", 404)
	partnerRequest(t, h, a.Token, "GET", app+"/repos", "", 401)
	if !bytes.Contains(partnerRequest(t, h, a.RecoveryKey, "GET", app+"/repos", "", 200), []byte(`"my-app"`)) {
		t.Fatal("missing non-public repository")
	}
	partnerRequest(t, h, a.RecoveryKey, "GET", app+"/repos/my-app/history", "", 200)
	details := partnerRequest(t, h, a.RecoveryKey, "GET", app, "", 200)
	if !bytes.Contains(details, []byte(`"my-app"`)) || bytes.Contains(details, []byte(a.Token)) || bytes.Contains(details, []byte(a.RecoveryKey)) {
		t.Fatal("unexpected management response")
	}
	var next issuedToken
	if json.Unmarshal(partnerRequest(t, h, a.RecoveryKey, "POST", app+"/tokens", "", 201), &next) != nil {
		t.Fatal("issue failed")
	}
	for range 30 {
		partnerRequest(t, h, a.RecoveryKey, "POST", app+"/tokens", "", 201)
	}
	partnerRequest(t, h, a.RecoveryKey, "POST", app+"/tokens", "", 429)
	partnerRequest(t, h, a.RecoveryKey, "DELETE", app+"/tokens/"+a.TokenID, "", 204)
	partnerRequest(t, h, a.RecoveryKey, "POST", app+"/tokens", "", 201)
	partnerRequest(t, h, a.Token, "PUT", repos+"revoked", "", 401)
	partnerRequest(t, h, next.Token, "PUT", repos+"renewed", "", 201)
	if _, err = db.Exec(`INSERT INTO mirror.repositories(repo_id,owner_id) SELECT 'r'||n,$1 FROM generate_series(1,98) n`, a.AppID); err != nil {
		t.Fatal(err)
	}
	partnerRequest(t, h, next.Token, "PUT", repos+"overflow", "", 429)
	large := httptest.NewRequest("PUT", repos+"my-app/objects/"+strings.Repeat("a", 64), nil)
	large.ContentLength = (50 << 20) + 1
	large.Header.Set("Authorization", "Bearer "+next.Token)
	large.Header.Set("Content-Type", "application/octet-stream")
	denied := httptest.NewRecorder()
	h.ServeHTTP(denied, large)
	if denied.Code != 429 {
		t.Fatalf("oversized object returned %d", denied.Code)
	}
	if _, err = db.Exec(`UPDATE mirror.partners SET used_bytes=1073741824 WHERE partner_id=$1`, a.AppID); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("PUT", repos+"my-app/objects/"+fmt.Sprintf("%x", sha256.Sum256([]byte("x"))), strings.NewReader("x"))
	r.Header.Set("Content-Type", "application/octet-stream")
	r.Header.Set("Authorization", "Bearer "+next.Token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 429 {
		t.Fatalf("over-quota upload returned %d", w.Code)
	}
	if _, err = db.Exec(`UPDATE mirror.partners SET disabled=true WHERE partner_id=$1`, a.AppID); err != nil {
		t.Fatal(err)
	}
	partnerRequest(t, h, a.RecoveryKey, "POST", app+"/tokens", "", 401)
	t.Run("registration window", func(t *testing.T) {
		if _, err := db.Exec(`UPDATE mirror.app_budget SET peer_per_minute=1`); err != nil {
			t.Fatal(err)
		}
		partnerRequest(t, h, "", "POST", apps, `{"name":"same peer"}`, 429)
		req := httptest.NewRequest("POST", apps, strings.NewReader(`{"name":"other peer"}`))
		req.RemoteAddr = "192.0.2.10:1234"
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 201 {
			t.Fatalf("another source got %d", rec.Code)
		}
		if _, err := db.Exec(`UPDATE mirror.partners SET registered_at=now()-interval '2 minutes' WHERE registration_peer='192.0.2.1'`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO mirror.partners(partner_id,registered_at) SELECT 'recent-'||n, now() FROM generate_series(1,59) n`); err != nil {
			t.Fatal(err)
		}
		partnerRequest(t, h, "", "POST", apps, `{"name":"limited"}`, 429)
		if _, err := db.Exec(`UPDATE mirror.partners SET registered_at=now()-interval '61 seconds' WHERE partner_id='recent-1'`); err != nil {
			t.Fatal(err)
		}
		partnerRequest(t, h, "", "POST", apps, `{"name":"accepted"}`, 201)
		if _, err := db.Exec(`UPDATE mirror.partners SET registered_at=now()-interval '2 minutes'; UPDATE mirror.app_budget SET max_apps=62`); err != nil {
			t.Fatal(err)
		}
		partnerRequest(t, h, "", "POST", apps, `{"name":"at-capacity"}`, 429)
	})
}

func TestPartnerImportErrors(t *testing.T) {
	version := strings.Repeat("a", 64)
	var status int
	var reply string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || r.URL.Path != "/internal/v1/partner/imports/retry" {
			t.Errorf("unexpected import endpoint %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(status)
		fmt.Fprint(w, reply)
	}))
	defer server.Close()
	t.Setenv("RESCRATCH_GIT_URL", server.URL)
	t.Setenv("RESCRATCH_STORAGE_TOKEN", "internal")
	t.Setenv("RESCRATCH_PARTNER_TOKEN", "")
	check := func(want string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		err := run(t.Context(), append([]string{"repo", "import", "42"}, args...), &out)
		if err == nil || !strings.Contains(err.Error(), want) || out.Len() != 0 {
			t.Fatalf("expected %q with no receipt, got %v", want, err)
		}
	}
	check("RESCRATCH_PARTNER_TOKEN")
	t.Setenv("RESCRATCH_PARTNER_TOKEN", "partner")
	check("--request-id")
	check("invalid partner import request", "--request-id", "retry", "--version", "short")
	args := []string{"--request-id", "retry", "--version", version}
	status = 409
	check("请核对请求编号", args...)
	status, reply = 201, `{`
	check("unexpected EOF", args...)
	status, reply = 200, fmt.Sprintf(`{"repoId":"copy","commitId":"one","sourceVersion":%q}`, strings.Repeat("b", 64))
	check("invalid import receipt", args...)
}
