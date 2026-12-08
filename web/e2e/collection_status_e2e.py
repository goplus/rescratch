"""Browser acceptance for collection status using fixed responses or real local services.

Fixed responses: python web/e2e/collection_status_e2e.py http://127.0.0.1:5173
Live responses: apply collection_status_seed.sql to a fresh, migrated test database.
Start Web and Sync against that database, and point Vite's API_PROXY_TARGET at Web.
Add --live to use the local services.
"""
import argparse
import re
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright


OLD_RUN = "00000000-0000-0000-0000-000000000011"
NEW_RUN = "00000000-0000-0000-0000-000000000012"
PROJECT_ID = 9007199254740993
FROM = "2026-12-06T08:00:00Z"
TO = "2026-12-07T08:00:00Z"
PREFIX = "/api/v1"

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


def verify_old_run(page):
    failures = page.get_by_role("table", name="本轮失败明细")
    expect(page.get_by_role("heading", name="采集轮次", exact=True)).to_be_visible()
    expect(failures.get_by_role("cell", name=str(PROJECT_ID), exact=True)).to_be_visible()
    expect(failures.get_by_role("cell", name="PROJECT_FILE_FORBIDDEN", exact=True)).to_be_visible()


def fixed(page, base):
    missing_run = "00000000-0000-0000-0000-000000000013"
    down = False
    empty = False
    page_error = True

    def serve(route):
        nonlocal page_error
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
            if down:
                return route.fulfill(status=404, body="Not Found")
            if more and page_error:
                page_error = False
                return route.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
            items = [] if empty else (
                [dict(OLD_FAILURE, runId=OLD_RUN)] if more else [dict(NEW_FAILURE, runId=NEW_RUN)])
            data = {
                "from": FROM, "to": TO, "limit": 1, "items": items,
                "counts": dict(complete=2, partial=1, inaccessible=1, failed=0 if empty else 3),
            }
            if not more and not empty:
                data["nextMarker"] = "next"
        else:
            raise AssertionError(path)
        route.fulfill(json=data)

    page.route(re.compile(r"/api/v1/collection-(runs|results)(?:[/?]|$)"), serve)
    open_status(page, base)
    expect(page.get_by_label("管理令牌")).to_have_count(0)

    expect(page.get_by_text("已处理 3 / 4 个作品")).to_be_visible()
    expect(page.get_by_text("过去 24 小时失败 3 次")).to_be_visible()
    table = page.get_by_role("table", name="最近失败明细")
    expect(table.get_by_role("cell", name="42", exact=True)).to_be_visible()
    page.get_by_role("button", name="加载更多").click()
    expect(page.get_by_role("alert")).to_contain_text("采集状态加载失败")
    expect(table.get_by_role("cell", name="42", exact=True)).to_be_visible()
    page.get_by_role("button", name="重试").click()
    table.get_by_role("link", name=OLD_RUN).click()
    expect(page).to_have_url(re.compile(f"/collection-status/runs/{OLD_RUN}$"))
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--browser-path")
    args = parser.parse_args()
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=args.browser_path)
        page = browser.new_page()
        (live if args.live else fixed)(page, args.base.rstrip("/"))
        browser.close()


if __name__ == "__main__":
    main()
