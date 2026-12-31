"""Run against Vite with Python Playwright and Chromium using local API fixtures."""

import argparse
from collections import Counter
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright


def verify(page, base):
    api = "/api/v1"
    comments = f"{api}/projects/100/comments"
    trend_path = f"{api}/projects/100/trends"
    pending_trends = []
    avatar = f"{api}/users/22/avatar"
    creator = dict(userId=22, username="creator", avatarPath=avatar)
    reader = dict(userId=21, username="reader")
    project = dict(projectId=100, title="First work", status="active", versionCount=0,
                   authorId=22, authorUsername="creator", authorAvatarPath=avatar)
    second = dict(project, projectId=101, title="Second work")
    legacy = dict(projectId=102, title="Legacy work", status="gone", versionCount=0,
                  authorUsername="legacy")
    plain_text = "<b>comment</b>\nsecond line"
    bio = "<em>bio</em>\nsecond line"
    first = dict(commentId=501, author=reader, content="\n" * 51 + plain_text + "\n" * 4,
                 createdAt="2026-12-10T10:30:00Z", isProjectAuthor=False)
    calls = Counter()
    external = []
    samples = {40: (15, 0, 12), 9: (10, 0, 11), 6: (12, 0, 8), 5: (16, 0, None), 0: (14, 0, 5)}
    page.on("request", lambda request: external.append(request.url) if not request.url.startswith(base) else None)

    def serve(route):
        url = urlsplit(route.request.url)
        path = url.path
        params = parse_qs(url.query)
        marker = params.get("marker", [None])[0]
        calls[path, marker] += 1
        if path == f"{api}/projects":
            author = params.get("authorId")
            if author:
                assert params["status"] == ["active"] and params["limit"] == ["20"]
            if author == ["22"]:
                body = dict(items=[second if marker else project], limit=20)
                if not marker:
                    body["nextMarker"] = "works+/="
            else:
                body = dict(items=[] if author else [project, second, legacy], limit=20)
        elif path in [f"{api}/projects/{item['projectId']}" for item in (project, second, legacy)]:
            body = next(item for item in (project, second, legacy) if path.endswith(f"/{item['projectId']}"))
        elif path.endswith("/versions"):
            body = dict(items=[], limit=20)
        elif path == f"{api}/users":
            body = (dict(items=[dict(userId=23, username="other", projectCount=1)], limit=20) if marker
                    else dict(items=[dict(creator, projectCount=2)], limit=20, nextMarker="authors+/="))
        elif path == f"{api}/users/22":
            body = dict(creator, bio=bio, projectCount=2)
        elif path == f"{api}/users/21":
            body = dict(reader, projectCount=0)
        elif path == avatar:
            return route.fulfill(status=404, json={"code": "AVATAR_NOT_FOUND"})
        elif path == comments:
            if not marker and calls[path, None] == 1:
                return route.fulfill(status=503, json={"code": "STORAGE_UNAVAILABLE"})
            body = (dict(items=[dict(first, commentId=500, content="Older comment")], limit=20)
                    if marker else dict(items=[first], limit=20, collectedCommentCount=2, nextMarker="roots+/="))
        elif path.endswith("/trends"):
            if path == trend_path and calls[path, None] == 1:
                pending_trends.append(route)
                return
            days = int(params["days"][0])
            from datetime import date, timedelta
            points = []
            for i in range(days):
                day = str(date(2026, 12, 10) - timedelta(days=days-i-1))
                point = dict(date=day, sampledAt=None, loves=None, favorites=None, views=None)
                age = days - i - 1
                if age in samples:
                    loves, favorites, views = samples[age]
                    point.update(sampledAt=day+"T10:00:00+08:00", loves=loves, favorites=favorites, views=views)
                points.append(point)
            body = dict(projectId=int(path.split("/")[-2]), days=days, timeZone="Asia/Shanghai", points=points)
        elif path == f"{api}/projects/101/comments":
            body = dict(items=[], limit=20, collectedCommentCount=0)
        else:
            return route.fulfill(status=404, json={"code": "NOT_FOUND"})
        route.fulfill(json=body)

    page.route("**/api/**", serve)
    page.goto(base)
    sidebar = page.get_by_role("link", name="作者", exact=True).first
    sidebar.click()
    expect(sidebar).to_have_attribute("aria-current", "page")
    expect(page.get_by_role("heading", name="作者", exact=True)).to_be_visible()
    expect(page.locator(".author-directory li").first).to_have_css("list-style-type", "none")
    page.get_by_role("button", name="加载更多作者").click()
    expect(page.get_by_text("@other", exact=True)).to_be_visible()
    page.get_by_text("@creator", exact=True).click()
    expect(sidebar).to_have_attribute("aria-current", "location")
    crumb = page.get_by_label("面包屑")
    expect(crumb).to_have_text("作者作者主页")
    crumb.get_by_role("link", name="作者", exact=True).click()
    expect(page.get_by_role("heading", name="作者", exact=True)).to_be_visible()
    page.goto(base)
    card = page.locator(".gallery-card").filter(has_text="First work")
    expect(card.get_by_role("link", name="@creator")).to_have_attribute("href", "/users/22")
    expect(card.locator(".gallery-avatar")).to_have_text("C")
    for selector in (".gallery-cover-wrap", "h2 a", "a.author-identity"):
        link = card.locator(selector)
        expect(link).to_have_css("text-decoration-line", "none")
        link.hover()
        expect(link).to_have_css("text-decoration-line", "none")
    expect(page.locator("a a")).to_have_count(0)
    expect(page.get_by_text("@legacy", exact=True)).to_be_visible()
    expect(page.get_by_role("link", name="@legacy")).to_have_count(0)
    page.get_by_role("button", name="表格").click()
    row = page.get_by_role("row").filter(has_text="First work")
    expect(row.get_by_role("link", name="@creator")).to_have_attribute("href", "/users/22")
    expect(row.locator(".gallery-avatar")).to_be_visible()
    row.get_by_role("link", name="First work").click()
    expect(page.get_by_role("heading", name="First work")).to_be_visible()

    discussion = page.get_by_role("region", name="评论")
    expect(discussion.get_by_role("alert")).to_be_visible()
    expect(discussion.get_by_text("暂未收录评论")).to_have_count(0)
    discussion.get_by_role("button", name="重试").click()
    expect(discussion.get_by_text("已收录 2 条一级评论", exact=True)).to_be_visible()
    for selector in (".project-byline a", ".comment-byline a"):
        author = page.locator(selector).first
        expect(author).to_have_css("text-decoration-line", "none")
        author.hover()
        expect(author).to_have_css("text-decoration-line", "none")
    prose = discussion.locator(".discussion-text").first
    assert prose.inner_text() == plain_text
    expect(prose.locator("b")).to_have_count(0)
    expect(prose).to_have_css("white-space", "pre-wrap")
    expect(discussion.locator("time").first).to_contain_text("02:30")
    expect(discussion.get_by_text("展开", exact=False)).to_have_count(0)
    trends = page.get_by_role("region", name="互动趋势")
    insights = page.get_by_role("navigation", name="作品导航").get_by_role("link", name="洞察", exact=True)
    expect(trends).to_have_count(0)
    assert calls[trend_path, None] == 0
    insights.click()
    expect(insights).to_have_attribute("aria-current", "page")
    expect(discussion).to_have_count(0)
    expect(trends.get_by_role("status")).to_have_text("正在读取趋势…")
    pending_trends.pop().fulfill(status=503, json={"code": "STORAGE_UNAVAILABLE"})
    expect(trends.get_by_role("alert")).to_contain_text("请求失败")
    trends.get_by_role("button", name="重试").click()
    expect(trends.get_by_role("link")).to_have_text(["浏览量", "点赞", "收藏"])
    expect(trends.get_by_role("heading", name="浏览量趋势")).to_be_visible()
    expect(trends.locator("strong")).to_have_text("−3")
    expect(trends.locator("figure")).to_have_count(1)
    expect(trends.locator("polyline")).to_have_css("stroke-dasharray", "none")
    page.get_by_role("link", name="版本与文件", exact=True).click()
    expect(trends).to_have_count(0)
    insights.click()
    trends.get_by_role("link", name="点赞").click()
    assert urlsplit(page.url).path == "/projects/100/insights/loves"
    expect(trends.locator(".trend-point")).to_have_count(3)
    last = trends.locator(".trend-point").last
    last.hover()
    expect(last.locator("span")).to_be_visible()
    expect(last).to_contain_text("10:00（上海时间） · 点赞 14 · 较上次 −2")
    for days, change in [(7, "+2"), (30, "+4"), (90, "−1")]:
        trends.get_by_role("button", name=f"近 {days} 天").click()
        expect(trends.locator("strong")).to_have_text(change)
    trends.get_by_role("link", name="收藏").click()
    expect(trends.get_by_role("button", name="近 90 天")).to_have_attribute("aria-pressed", "true")
    expect(trends.locator("strong")).to_have_count(0)
    coords = trends.locator("polyline").get_attribute("points").split()
    assert len(coords) == 5 and len({xy.split(",")[1] for xy in coords}) == 1
    page.go_back()
    expect(trends.get_by_role("heading", name="点赞趋势")).to_be_visible()
    page.go_forward()
    expect(trends.get_by_role("heading", name="收藏趋势")).to_be_visible()
    assert calls[trend_path, None] == 2
    page.get_by_role("link", name="作品信息", exact=True).click()
    assert not any("/replies" in path for path, _ in calls)
    discussion.get_by_role("button", name="加载更多评论").click()
    expect(discussion.get_by_text("Older comment")).to_be_visible()
    expect(discussion.get_by_text("已收录 2 条一级评论", exact=True)).to_be_visible()
    assert calls[comments, "roots+/="] == 1
    discussion.get_by_role("link", name="@reader").first.click()
    expect(page.get_by_role("heading", name="reader")).to_be_visible()
    expect(page.get_by_text("暂未收录该用户的公开作品")).to_be_visible()
    expect(page.locator(".user-profile .discussion-text")).to_have_count(0)

    page.goto(base + "/projects/100")
    page.locator(".project-byline").get_by_role("link", name="@creator").click()
    expect(sidebar).to_have_attribute("aria-current", "location")
    expect(crumb).to_have_text("作者作者主页")
    expect(page.get_by_role("heading", name="已收录作品 2")).to_be_visible()
    expect(page.locator(".user-profile .discussion-text")).to_have_count(0)
    page.get_by_role("button", name="加载更多作品").click()
    expect(page.locator(".gallery-card h2")).to_have_text(["First work", "Second work"])
    assert calls[f"{api}/projects", "works+/="] == 1
    page.get_by_role("heading", name="Second work").get_by_role("link").click()
    expect(discussion.get_by_text("暂未收录评论")).to_be_visible()

    samples = {8: (1, None, None), 0: (2, 0, None)}
    page.goto(base + "/projects/100/insights/loves?limit=20", wait_until="networkidle")
    expect(trends.get_by_text("仅有一天采样", exact=False)).to_be_visible()
    trends.get_by_role("button", name="近 30 天").click()
    expect(trends.locator("strong")).to_have_text("+1")
    trends.get_by_role("link", name="收藏").click()
    expect(page).to_have_url(base + "/projects/100/insights/favorites?limit=20")
    expect(trends.get_by_text("仅有一天采样", exact=False)).to_be_visible()
    trends.get_by_role("link", name="浏览量").click()
    expect(trends.get_by_text("该时段暂无采样。", exact=False)).to_be_visible()
    for samples in ({0: (0, 0, 1)}, {}):
        page.goto(base + "/projects/100/insights", wait_until="networkidle")
        expect(trends.get_by_role("heading", name="浏览量趋势")).to_be_visible()
        expect(trends.locator("figure")).to_have_count(0)
        expect(trends.locator(".trend-empty")).to_be_visible()
        expect(page.get_by_role("alert")).to_have_count(0)

    for path in ("/projects/100/history", "/projects/102"):
        before = calls.copy()
        page.goto(base + path, wait_until="networkidle")
        expect(discussion).to_have_count(0)
        assert not any(calls[key] != before[key] for key in calls if "/comments" in key[0])
    assert not external, external


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("--channel")
    args = parser.parse_args()
    with sync_playwright() as automation:
        browser = automation.chromium.launch(channel=args.channel)
        verify(browser.new_page(timezone_id="America/Los_Angeles"), args.url.rstrip("/"))
        browser.close()
    print("Passed author navigation, avatar fallback, trends and root comment pagination, and retry behavior.")
