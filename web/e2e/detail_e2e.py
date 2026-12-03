"""Browser acceptance with mocked HTTP responses (Python Playwright + Chromium).

Start Vite with VITE_EXPORT_ENABLED=true, then run:
python web/e2e/detail_e2e.py http://127.0.0.1:5173
The supplied URL is used only to load the local frontend.
"""
import sys
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright


A, B = "a" * 64, "b" * 64
WAV = "d" * 32 + ".wav"
PREFIX = "/api/v1/projects/100"
events = [
    dict(historyId=100, versionId=A, reason="content_reverted", observedComplete=True),
    dict(historyId=200, versionId=B, reason="content_changed", observedComplete=False),
    dict(historyId=300, versionId=A, reason="first_seen", observedComplete=False),
]
for hour, event in zip((2, 1, 0), events):
    event["observedAt"] = f"2026-12-02T0{hour}:00:00Z"


def version(sha):
    return dict(versionId=sha, format="scratch3_json", byteSize=1024,
                firstObservedAt=events[-1]["observedAt"], assetCount=1,
                missingAssetCount=int(sha == B), complete=sha == A)


def verify(page, base):
    requests = []
    fault = None
    version_fault = False
    available_events = events.copy()

    def serve(route):
        url = urlsplit(route.request.url)
        path = url.path.removeprefix(PREFIX)
        requests.append((path, url.query))
        if path == "":
            body = dict(projectId=100, title="Fixture", thumbnailPath=PREFIX + "/thumbnail", status="active", currentVersion=version(A))
        elif path == "/versions":
            if url.query and fault:
                return route.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
            body = dict(items=available_events[2:] if url.query else available_events[:2], limit=2)
            if not url.query and len(available_events) > 2:
                body["nextMarker"] = "next"
        elif path == "/resolve":
            body = events[0]
        elif path.startswith("/history/"):
            event = next((e for e in available_events if str(e["historyId"]) == path.split("/")[-1]), None)
            if not event:
                return route.fulfill(status=404, json={"code": "HISTORY_NOT_FOUND"})
            body = dict(event=event, projectId=100, attributes={"title": "Archived title", "description": "Archived description"},
                        metrics=dict(observedAt=event["observedAt"], views=17),
                        missingAssets=[] if event["observedComplete"] else [{"md5ext": WAV, "reason": "missing"}])
        elif path.endswith("/export"):
            return route.fulfill(body=b"fixture", headers={"Content-Disposition": 'attachment; filename="fixture.zip"'})
        elif path in ("/versions/" + A, "/versions/" + B):
            if version_fault:
                return route.fulfill(status=503, json={"code": "SERVICE_UNAVAILABLE"})
            sha = path.split("/")[-1]
            body = dict(version=version(sha), assets=[dict(md5ext=WAV, status="ok" if sha == A else "missing")])
        else:
            return route.fulfill(status=404, json={"code": "VERSION_NOT_FOUND"})
        route.fulfill(json=body)

    page.route("**/api/**", serve)
    page.goto(base + "/projects/100")
    page.get_by_role("link", name="版本与文件").click()
    expect(page.get_by_role("table")).to_contain_text("已归档")
    expect(page.get_by_role("button", name="导出当前版本")).to_be_enabled()
    expect(page.get_by_text("已加载 2 条")).to_be_visible()
    fault = True
    page.get_by_role("button", name="加载更多").click()
    expect(page.get_by_text("已加载 2 条")).to_be_visible()
    fault = False
    page.get_by_role("button", name="重试").click()
    expect(page.get_by_role("button", name="采集记录")).to_have_count(0)
    page.get_by_role("combobox", name="选择版本或采集记录", exact=False).click()
    first = page.get_by_role("option", name="首次收录", exact=False)
    expect(first).to_contain_text("当时不完整")
    first.click()
    expect(page.get_by_role("columnheader", name="当时", exact=True)).to_be_visible()
    expect(page.locator(".version-toolbar + [data-slot=table-container]")).to_be_visible()
    expect(page.get_by_role("heading", name="Archived title")).to_be_visible()
    page.get_by_role("link", name="作品信息", exact=True).click()
    expect(page.get_by_text("Archived description")).to_be_visible()
    expect(page.locator(".batch-facts dd").filter(has_text=WAV)).to_have_count(1)
    page.get_by_role("link", name="版本与文件", exact=True).click()
    row = page.locator("tbody tr").filter(has_text=WAV)
    expect(row).to_contain_text("已归档")
    expect(row).to_contain_text("当时缺失")
    with page.expect_download() as download:
        page.get_by_role("button", name="导出 ZIP").click()
    assert ("/versions/" + A, "") in requests[-2:]
    assert download.value.url.endswith("/versions/" + A + "/export")
    page.goto(base + "/projects/100/history/100")
    expect(page.get_by_text("当时已归档", exact=True)).to_be_visible()
    page.get_by_role("link", name="作品信息", exact=True).click()
    expect(page.get_by_text("无缺件", exact=True)).to_be_visible()
    page.goto(base + "/projects/100/versions/" + B)
    button = page.get_by_role("button", name="仍要导出不完整包")
    expect(button).to_be_enabled()
    page.wait_for_load_state("networkidle")
    before = len(requests)
    page.once("dialog", lambda dialog: dialog.dismiss())
    button.click()
    assert len(requests) == before
    page.once("dialog", lambda dialog: dialog.accept())
    with page.expect_download() as download:
        button.click()
    assert requests[before] == ("/versions/" + B, "")
    assert download.value.url.endswith("/versions/" + B + "/export?allowIncomplete=true")
    version_fault = True
    page.goto(base + "/projects/100/history/200/info")
    expect(page.get_by_role("alert")).to_contain_text("请求失败")
    expect(page.get_by_role("heading", name="Archived title")).to_be_visible()
    expect(page.get_by_text("Archived description")).to_be_visible()
    expect(page.locator(".batch-stats dd").first).to_have_text("17")
    expect(page.locator(".batch-facts")).to_contain_text(WAV)
    expect(page.locator(".archive-hash code")).to_have_text(B)
    expect(page.get_by_text("源码大小", exact=True)).to_have_count(0)
    version_fault = False
    before = len(requests)
    page.locator(".batch-facts").get_by_role("button", name="重试").click()
    expect(page.get_by_text("1024 字节")).to_be_visible()
    assert requests[before:] == [("/versions/" + B, "")]
    version_fault = True
    page.goto(base + "/projects/100/versions/" + B + "/info")
    expect(page.get_by_role("alert")).to_contain_text("请求失败")
    expect(page.get_by_text("尚未归档源码。")).to_have_count(0)
    version_fault = False
    page.get_by_role("button", name="重试").click()
    expect(page.get_by_text("所选版本", exact=True)).to_be_visible()
    selector = page.get_by_role("combobox", name="选择版本或采集记录", exact=False)
    expect(selector).to_contain_text("源码版本 · " + B[:12])
    selector.click()
    expect(page.get_by_role("option")).to_have_count(2)
    expect(page.get_by_role("option", name="当前版本", exact=False)).to_have_count(1)
    expect(page.get_by_text("版本记录", exact=True)).to_have_count(0)
    page.get_by_role("option", name="源码变更", exact=False).click()
    expect(page).to_have_url(base + "/projects/100/history/200/info")
    selector.click()
    page.get_by_role("option", name="恢复旧版", exact=False).click()
    expect(page).to_have_url(base + "/projects/100/history/100/info")
    expect(page.get_by_role("heading", name="Archived title")).to_be_visible()
    expect(page.get_by_text("当前作品封面（当时未记录）")).to_be_visible()
    selector.click()
    page.get_by_role("option", name="源码变更", exact=False).click()
    expect(page).to_have_url(base + "/projects/100/history/200/info")
    # Revisit a cached event after the server has merged it out of the history.
    available_events.remove(events[0])
    selector.click()
    with page.expect_response(lambda r: r.url.endswith("/history/100") and r.status == 404):
        page.get_by_role("option", name="恢复旧版", exact=False).click()
    expect(page.get_by_role("alert")).to_contain_text("找不到这条采集记录")
    expect(page.get_by_role("heading", name="Archived title")).to_have_count(0)
    before = len(requests)
    page.get_by_role("link", name="返回历史列表").click()
    expect(page).to_have_url(base + "/projects/100/history")
    selector.click()
    expect(page.get_by_role("option", name="首次收录", exact=False)).to_be_visible()
    expect(page.get_by_role("option", name="恢复旧版", exact=False)).to_have_count(0)
    assert [query for path, query in requests[before:] if path == "/versions"] == [""]
    available_events[:] = events
    page.goto(base + "/projects/100/history/999")
    page.get_by_role("link", name="返回历史列表").click()
    expect(page.get_by_text("已加载 2 条")).to_be_visible()


if __name__ == "__main__":
    with sync_playwright() as automation:
        browser = automation.chromium.launch()
        verify(browser.new_page(timezone_id="America/Los_Angeles"), sys.argv[1].rstrip("/"))
        browser.close()
    print("Passed mocked four-route acceptance and native download request checks.")
