"""Browser acceptance for collection status using fixed responses or real local services.

Fixed responses: python web/e2e/collection_status_e2e.py http://127.0.0.1:5173
Live responses: apply collection_status_seed.sql to a fresh, migrated test database.
Start archive with local Storage and start Web with its read-only archive token.
Start Sync against the same database, and point Vite's API_PROXY_TARGET at Web.
Set RESCRATCH_STORAGE_TOKEN and publish the archive fixture:
python web/e2e/collection_status_publish.py http://127.0.0.1:8092
Add --live to use the local services.
"""
import argparse
import hashlib
import os
import re
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright


OLD_RUN = "00000000-0000-0000-0000-000000000011"
NEW_RUN = "00000000-0000-0000-0000-000000000012"
PROJECT_ID = 9007199254740993
FROM = "2026-12-06T08:00:00Z"
TO = "2026-12-07T08:00:00Z"
LATER_TO = "2026-12-07T09:00:00Z"
PREFIX = "/api/v1"
VERSION_A, VERSION_B = (hashlib.sha256(raw).hexdigest() for raw in (b"{}", b"{ }"))
SCHEDULE_API = "/api/v1/schedule/submissions"

OLD_FAILURE = dict(projectId=PROJECT_ID, status="failed", phase="downloading",
                   attemptCount=3, finishedAt="2026-12-07T06:20:10Z",
                   errorCode="PROJECT_FILE_FORBIDDEN")
NEW_FAILURE = dict(projectId=42, status="failed", phase=None, attemptCount=1,
                   finishedAt="2026-12-07T07:20:10Z")


def run(run_id, total, current, complete, failed):
    return dict(runId=run_id, status="running" if current else "succeeded",
                startedAt="2026-12-06T07:00:00Z", configuredProjectCount=total,
                pendingCount=0, collectingCount=current, completeCount=complete,
                partialCount=0, inaccessibleCount=0, failedCount=failed)


def open_status(page, base):
    page.goto(base)
    page.get_by_role("link", name="采集状态", exact=True).click()
    expect(page.get_by_role("heading", name="采集状态", exact=True)).to_be_visible()
    expect(page.get_by_role("banner").get_by_text("采集状态", exact=True)).to_have_count(0)


def verify_old_run(page):
    failures = page.get_by_role("table", name="本轮失败明细")
    expect(page.get_by_role("heading", name="采集轮次", exact=True)).to_be_visible()
    expect(failures.get_by_role("cell", name=str(PROJECT_ID), exact=True)).to_be_visible()
    expect(failures.get_by_role("cell", name="PROJECT_FILE_FORBIDDEN", exact=True)).to_be_visible()


def verify_submissions(page, base):
    failed = dict(status="failed", runId=None, attemptCount=1,
                  startedAt=FROM, updatedAt=TO, errorCode="INVALID_PROJECT_LIST")
    accepted = dict(status="accepted", runId=OLD_RUN, attemptCount=2,
                    startedAt=FROM, updatedAt=TO, errorCode=None)
    outcome = 200

    def serve(route):
        assert "authorization" not in route.request.headers
        if outcome == 503:
            return route.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
        q = parse_qs(urlsplit(route.request.url).query)
        data = {"from": None, "to": TO, "limit": int(q["limit"][0]), "items": []}
        if outcome == 200:
            data["items"] = [accepted] if q.get("marker") == ["submissions-next"] else [failed]
            if q.get("status") == ["accepted"]:
                data["items"] = [accepted]
            elif q["limit"] == ["15"] and "marker" not in q:
                data["nextMarker"] = "submissions-next"
        route.fulfill(json=data)

    page.route(f"**{SCHEDULE_API}?**", serve)
    page.goto(f"{base}/collection-status")
    section = page.get_by_role("region", name="调度提交")
    expect(section.get_by_label("管理令牌")).to_have_count(0)
    latest = section.get_by_role("table", name="最新调度提交")
    expect(latest).to_contain_text("提交失败")
    expect(latest).to_contain_text("INVALID_PROJECT_LIST")
    section.get_by_role("button", name="展开提交历史").click()
    section.get_by_role("button", name="加载更多提交").click()
    history = section.get_by_role("table", name="调度提交历史")
    expect(history.get_by_role("row")).to_have_count(3)
    section.get_by_label("提交状态").select_option("accepted")
    expect(history.get_by_role("row")).to_have_count(2)
    expect(history).to_contain_text("已受理")

    outcome = 503
    section.get_by_role("button", name="刷新调度").click()
    expect(section.get_by_role("alert")).to_contain_text("采集状态加载失败")
    expect(section.get_by_text("暂无调度提交")).to_have_count(0)
    outcome = 204
    section.get_by_role("button", name="重试").click()
    expect(section.get_by_text("暂无调度提交")).to_be_visible()

    outcome = 200
    section.get_by_role("button", name="刷新调度").click()
    expect(latest).to_contain_text("INVALID_PROJECT_LIST")
    expect(history).to_contain_text("已受理")
    history.get_by_role("link", name=OLD_RUN).click()
    verify_old_run(page)
    page.get_by_role("navigation", name="面包屑").get_by_role("link", name="采集状态").click()
    expect(latest).to_contain_text("INVALID_PROJECT_LIST")


def fixed(page, base):
    missing_run = "00000000-0000-0000-0000-000000000013"
    down = False
    empty = False
    page_error = True
    pending_archive = None
    archive_empty = True
    latest_to = TO
    failures_to = TO
    failure_markers = []
    page.clock.install()

    def serve(route):
        nonlocal page_error, pending_archive
        url = urlsplit(route.request.url)
        q = parse_qs(url.query)
        path = url.path.removeprefix(PREFIX)
        assert "authorization" not in route.request.headers
        if path == "/collection-runs":
            assert q == {"limit": ["1"]}
            data = dict(items=[run(NEW_RUN, 4, 1, 1, 2)], limit=1)
        elif path in (f"/collection-runs/{missing_run}", f"/collection-runs/{missing_run}/results"):
            return route.fulfill(status=404, json={"code": "COLLECTION_RUN_NOT_FOUND"})
        elif path == f"/collection-runs/{OLD_RUN}":
            data = run(OLD_RUN, 2, 0, 1, 1)
        elif path == f"/collection-runs/{OLD_RUN}/results":
            assert q == {"status": ["failed"]}
            data = dict(items=[OLD_FAILURE], limit=50)
        elif path == "/collection-results":
            assert q.get("status") == ["failed"]
            more = q.get("marker") == ["next"]
            failure_markers.append(q.get("marker"))
            if down:
                return route.fulfill(status=404, body="Not Found")
            if more and page_error:
                page_error = False
                return route.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
            items = [] if empty else (
                [dict(OLD_FAILURE, runId=OLD_RUN)] if more else [dict(NEW_FAILURE, runId=NEW_RUN)])
            data = {
                "from": FROM if failures_to == TO else "2026-12-06T09:00:00Z",
                "to": failures_to, "limit": 1, "items": items,
                "counts": dict(complete=2, partial=1, inaccessible=1, failed=0 if empty else 3),
            }
            if not more and not empty:
                data["nextMarker"] = "next"
        elif path == "/schedule/submissions":
            data = {"from": None, "to": TO, "limit": 1, "items": []}
        elif path == "/archive-events":
            kind = q["kind"][0]
            more = q.get("marker") == ["archive-next"]
            if more and pending_archive is None:
                pending_archive = route
                return
            until = q.get("to", [latest_to])[0]
            data = {"from": None, "to": until, "limit": 1, "items": []}
            if kind == "first_archive" or not archive_empty:
                project = 42 if more else 99 if kind == "first_archive" and until == LATER_TO else PROJECT_ID
                data["items"] = [dict(kind=kind, projectId=project,
                                      versionId=VERSION_A if kind == "first_archive" else VERSION_B,
                                      publishedAt=OLD_FAILURE["finishedAt"],
                                      collectionStatus="partial" if kind == "first_archive" else "complete")]
            if kind == "first_archive" and not more:
                data["nextMarker"] = "archive-next"
        else:
            raise AssertionError(path)
        route.fulfill(json=data)

    page.route(re.compile(r"/api/v1/(?:collection-(?:runs|results)|archive-events|schedule/submissions)(?:[/?]|$)"), serve)
    open_status(page, base)
    expect(page.get_by_role("region", name="调度提交").get_by_text("暂无调度提交")).to_be_visible()
    archives = page.get_by_role("region", name="最近收录")
    first = archives.get_by_role("table", name="首次收录")
    expect(first).to_contain_text("部分缺件")
    expect(first).to_contain_text(str(PROJECT_ID))
    pagination = archives.get_by_role("navigation", name="最近收录分页")
    expect(pagination.get_by_label("第 1 页", exact=True)).to_have_attribute("aria-current", "page")
    pagination.get_by_role("link", name="第 2 页", exact=True).click()
    expect(first.get_by_role("columnheader", name="作品 ID")).to_be_visible()
    expect(first.get_by_role("status")).to_have_text("正在读取最近收录…")
    expect(first.get_by_role("link")).to_have_count(0)
    assert pending_archive is not None
    pending_archive.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
    expect(archives.get_by_role("alert")).to_contain_text("采集状态加载失败")
    archives.get_by_role("button", name="重试").click()
    expect(first.get_by_role("cell", name="42", exact=True)).to_be_visible()
    expect(first.get_by_role("cell", name=str(PROJECT_ID), exact=True)).to_have_count(0)
    expect(pagination.get_by_label("第 2 页", exact=True)).to_have_attribute("aria-current", "page")
    latest_to = LATER_TO
    page.go_back()
    page.reload()
    expect(first.get_by_role("cell", name=str(PROJECT_ID), exact=True)).to_be_visible()
    assert parse_qs(urlsplit(page.url).query)["archiveTo"] == [TO]
    pagination.get_by_role("link", name="下一页", exact=True).click()
    first.get_by_role("link", name=VERSION_A[:12]).click()
    expect(page).to_have_url(re.compile(f"/projects/42/versions/{VERSION_A}\\?"))
    assert parse_qs(urlsplit(page.url).query)["archiveTo"] == [TO]
    page.get_by_role("link", name="返回最近收录", exact=True).click()
    expect(pagination.get_by_label("第 2 页", exact=True)).to_have_attribute("aria-current", "page")
    expect(first.get_by_role("cell", name="42", exact=True)).to_be_visible()
    page.reload()
    pagination.get_by_role("link", name="上一页").click()
    expect(first.get_by_role("cell", name=str(PROJECT_ID), exact=True)).to_be_visible()
    archives.get_by_role("button", name="刷新收录").click()
    expect(first.get_by_role("cell", name="99", exact=True)).to_be_visible()
    archives.get_by_role("button", name="新版本").click()
    expect(archives.get_by_text("暂无新版本")).to_be_visible()
    archive_empty = False
    archives.get_by_role("button", name="刷新收录").click()
    expect(archives.get_by_role("link", name=VERSION_B[:12])).to_have_attribute(
        "href", re.compile(f"^/projects/{PROJECT_ID}/versions/{VERSION_B}\\?archiveKind=new_version&archiveTo="))
    archives.get_by_role("button", name="首次收录").click()
    expect(first.get_by_role("row")).to_have_count(2)

    expect(page.get_by_text("已处理 3 / 4 个作品")).to_be_visible()
    expect(page.get_by_text("过去 24 小时失败 3 次")).to_be_visible()
    table = page.get_by_role("table", name="最近失败明细")
    expect(table.get_by_role("cell", name="42", exact=True)).to_be_visible()
    failures = page.get_by_role("region", name="最近失败")
    failures.get_by_role("button", name="加载更多").click()
    expect(failures.get_by_role("alert")).to_contain_text("采集状态加载失败")
    expect(table.get_by_role("cell", name="42", exact=True)).to_be_visible()
    failures.get_by_role("button", name="重试").click()
    table.get_by_role("link", name=OLD_RUN).click()
    assert urlsplit(page.url).path == f"/collection-status/runs/{OLD_RUN}"
    verify_old_run(page)
    page.get_by_role("navigation", name="面包屑").get_by_role("link", name="采集状态").click()

    down = True
    page.get_by_role("button", name="刷新", exact=True).click()
    expect(page.get_by_role("alert")).to_contain_text("采集状态加载失败")
    expect(page.get_by_text("已处理 3 / 4 个作品")).to_be_visible()
    expect(page.get_by_text("过去 24 小时无失败")).to_have_count(0)
    down = False
    empty = True
    page.get_by_role("button", name="重试").click()
    expect(page.get_by_text("过去 24 小时无失败")).to_be_visible()

    recent = page.get_by_role("region", name="最近失败")
    expect(recent.locator(f'time[datetime="{TO}"]')).to_contain_text("16:00:00")
    failures_to = LATER_TO
    empty = False
    page.clock.fast_forward(5 * 60_000)
    expect(recent.locator(f'time[datetime="{LATER_TO}"]')).to_contain_text("17:00:00")
    expect(recent.get_by_text("过去 24 小时失败 3 次")).to_be_visible()
    recent.get_by_role("button", name="加载更多").click()
    expect(recent.get_by_role("link", name=OLD_RUN)).to_be_visible()
    failure_markers.clear()
    page.clock.fast_forward(5 * 60_000)
    expect(recent.get_by_role("button", name="加载更多")).to_be_enabled()
    expect(recent.get_by_role("link", name=OLD_RUN)).to_have_count(0)
    assert failure_markers == [None], failure_markers

    verify_submissions(page, base)
    page.goto(f"{base}/collection-status/runs/{OLD_RUN}")
    verify_old_run(page)

    page.goto(f"{base}/collection-status/runs/{missing_run}")
    expect(page.get_by_role("alert")).to_have_text(["采集轮次不存在。", "采集轮次不存在。"])
    expect(page.get_by_role("button", name="重试")).to_have_count(0)


def live(page, base):
    open_status(page, base)
    expect(page.get_by_text("已处理 4 / 4 个作品")).to_be_visible()
    expect(page.get_by_text("过去 24 小时失败 3 次")).to_be_visible()
    table = page.get_by_role("table", name="最近失败明细")
    expect(table.get_by_role("row")).to_have_count(4)
    table.get_by_role("link", name=OLD_RUN).click()
    verify_old_run(page)
    page.go_back()
    archives = page.get_by_role("region", name="最近收录")
    first = archives.get_by_role("table", name="首次收录")
    expect(first.get_by_role("row")).to_have_count(2)
    expect(first).to_contain_text("部分缺件")
    archives.get_by_role("button", name="新版本").click()
    versions = archives.get_by_role("table", name="新版本")
    expect(versions.get_by_role("row")).to_have_count(2)
    versions.get_by_role("link", name=VERSION_B[:12]).click()
    expect(page).to_have_url(re.compile(f"/projects/{PROJECT_ID}/versions/{VERSION_B}\\?archiveKind=new_version&archiveTo="))
    expect(page.get_by_role("heading", name="归档验收作品", exact=True)).to_be_visible()
    page.get_by_role("link", name="作品信息", exact=True).click()
    page.get_by_role("link", name="返回最近收录", exact=True).click()
    expect(versions.get_by_role("link", name=VERSION_B[:12])).to_be_visible()
    if os.environ.get("RESCRATCH_E2E_SUBMISSIONS"):
        verify_live_submissions(page)


def verify_live_submissions(page):
    section = page.get_by_role("region", name="调度提交")
    latest = section.get_by_role("table", name="最新调度提交")
    expect(latest).to_contain_text("INVALID_PROJECT_LIST")
    section.get_by_role("button", name="展开提交历史").click()
    section.get_by_label("提交状态").select_option("accepted")
    run_link = section.get_by_role("table", name="调度提交历史").get_by_role("link").first
    expect(run_link).to_be_visible()
    run_link.click()
    expect(page).to_have_url(re.compile(r"/collection-status/runs/[0-9a-f-]+$"))
    expect(page.get_by_role("heading", name="采集轮次", exact=True)).to_be_visible()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--browser-path")
    args = parser.parse_args()
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=args.browser_path)
        page = browser.new_page(timezone_id="Asia/Shanghai")
        (live if args.live else fixed)(page, args.base.rstrip("/"))
        browser.close()


if __name__ == "__main__":
    main()
