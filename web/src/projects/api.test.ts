import { afterEach, expect, it, vi } from "vitest";
import { getHistory, getProject, getUser, getVersionAssets, getVersionExport, listComments, listHistory, listProjects, listReplies } from "./api";

afterEach(() => vi.unstubAllGlobals());

it("keeps the search, status and opaque marker when requesting another page", async () => {
  const fetch = vi.fn().mockResolvedValue(Response.json({ items: [], limit: 20 }));
  vi.stubGlobal("fetch", fetch);
  const filters = { q: "游&戏+%", status: "active", limit: 20, marker: "a+b/c=" } as const;
  const { signal } = new AbortController();
  const result = await listProjects(filters, signal);
  const [path, options] = fetch.mock.calls[0];
  const url = new URL(path, "http://localhost");
  expect(url.pathname).toBe("/api/v1/projects");
  expect(Object.fromEntries(url.searchParams)).toEqual({ ...filters, limit: "20" });
  expect(options.signal).toBe(signal);
  expect(result).toEqual({ data: { items: [], limit: 20 }, source: null });
});

it("keeps author IDs exact and binds filtered project pages to the same author", async () => {
  const authorId = "9223372036854775807";
  const avatarPath = `/api/v1/users/${authorId}/avatar`;
  const author = `"authorId":${authorId},"authorAvatarPath":"${avatarPath}","authorUsername":"creator"`;
  const fetch = vi.fn()
    .mockResolvedValueOnce(new Response(`{"items":[{"projectId":100,"status":"active","versionCount":0,${author}}],"limit":20}`))
    .mockResolvedValueOnce(new Response(`{"projectId":100,"status":"active",${author}}`))
    .mockResolvedValueOnce(new Response(`{"userId":${authorId},"username":"creator","avatarPath":"${avatarPath}","bio":"","projectCount":0}`));
  vi.stubGlobal("fetch", fetch);
  const { data: projects } = await listProjects({ authorId, limit: 20, marker: "a+b/=", status: "active" });
  const { data: project } = await getProject("100");
  const { data: profile } = await getUser(authorId);
  expect(projects.items[0]).toMatchObject({ authorId, authorAvatarPath: avatarPath });
  expect(project).toMatchObject({ authorId, authorAvatarPath: avatarPath });
  expect(profile).toEqual({ userId: authorId, username: "creator", avatarPath, bio: "", projectCount: "0" });
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    `/api/v1/projects?status=active&authorId=${authorId}&limit=20&marker=a%2Bb%2F%3D`,
    "/api/v1/projects/100",
    `/api/v1/users/${authorId}`,
  ]);
});

it("reads comment and reply pages with separate cursors, totals and reply targets", async () => {
  const commentId = "9223372036854775807";
  const createdAt = "2026-12-10T18:30:00.123456789+08:00";
  const reader = { userId: 21, username: "reader" };
  const creator = { userId: 22, username: "creator" };
  const fetch = vi.fn()
    .mockResolvedValueOnce(new Response(JSON.stringify({
      items: [{ commentId: "root", author: reader, content: "<b>text</b>\nnext", createdAt, replyCount: 2, isProjectAuthor: false }],
      collectedCommentCount: 3, limit: 20, nextMarker: "root+/=",
    }).replace('"root"', commentId)))
    .mockResolvedValueOnce(Response.json({ items: [], limit: 20 }))
    .mockResolvedValueOnce(new Response(JSON.stringify({
      items: [{ commentId: 502, parentId: "root", author: creator, replyTo: reader, content: "reply", createdAt, isProjectAuthor: true }],
      limit: 20,
    }).replace('"root"', commentId)))
    .mockResolvedValueOnce(Response.json({ items: [], limit: 20 }));
  vi.stubGlobal("fetch", fetch);
  const { signal } = new AbortController();
  const { data: first } = await listComments("100", undefined, signal);
  const { data: next } = await listComments("100", first.nextMarker, signal);
  const { data: replies } = await listReplies("100", first.items[0].commentId, undefined, signal);
  await listReplies("100", commentId, "reply+/=", signal);

  expect(first.collectedCommentCount).toBe("3");
  expect(first.items[0]).toMatchObject({ commentId, replyCount: "2", content: "<b>text</b>\nnext", isProjectAuthor: false });
  expect(next).toEqual({ items: [], limit: 20 });
  expect(replies.items[0]).toMatchObject({
    commentId: "502", parentId: commentId, author: { userId: "22" }, replyTo: { userId: "21" }, isProjectAuthor: true,
  });
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    "/api/v1/projects/100/comments?limit=20",
    "/api/v1/projects/100/comments?limit=20&marker=root%2B%2F%3D",
    `/api/v1/projects/100/comments/${commentId}/replies?limit=20`,
    `/api/v1/projects/100/comments/${commentId}/replies?limit=20&marker=reply%2B%2F%3D`,
  ]);
  expect(fetch.mock.calls.every(([, options]) => options.signal === signal)).toBe(true);
});

it("preserves int64 IDs and metrics, known zero, unknown fields and fixture provenance", async () => {
  const id = "9223372036854775807";
  const body = `{"projectId":${id},"status":"active","metrics":{"observedAt":"2026-12-02T00:00:00Z","views":0,"loves":${id}}}`;
  const fetch = vi.fn().mockResolvedValue(new Response(body, {
    headers: { "X-Rescratch-Data-Source": "fixture" },
  }));
  vi.stubGlobal("fetch", fetch);
  const { data, source } = await getProject(id);
  expect(fetch.mock.calls[0][0]).toBe(`/api/v1/projects/${id}`);
  expect(source).toBe("fixture");
  expect(data.projectId).toBe(id);
  expect(data.metrics?.views).toBe("0");
  expect(data.metrics?.loves).toBe(id);
  expect(data.metrics?.comments).toBeUndefined();
});

it("passes through the API error code and request ID", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({
    code: "PROJECT_NOT_FOUND", message: "project not found", requestId: "test-request",
  }, { status: 404, headers: { "X-Rescratch-Data-Source": "fixture" } })));
  await expect(getProject("999")).rejects.toMatchObject({
    status: 404, source: "fixture", code: "PROJECT_NOT_FOUND", requestId: "test-request",
  });
});

it("keeps the HTTP status when a proxy returns a non-JSON error", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("", { status: 502 })));
  await expect(listProjects({})).rejects.toMatchObject({ status: 502, message: "HTTP 502" });
});

it.each([{}, { items: [null], limit: 20 }, { items: [], limit: "20" }])("rejects invalid list responses", async body => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json(body)));
  await expect(listProjects({})).rejects.toThrow("数据格式");
});

it("validates nested fields before rendering details", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({ projectId: 100, status: "active", title: {} })));
  await expect(getProject("100")).rejects.toThrow("数据格式");
});

it("carries history cursors unchanged and preserves int64 event identities for repeated content", async () => {
  const event = { historyId: 1, versionId: "a".repeat(64), reason: "first_seen", observedAt: "2026-12-02T00:00:00Z", observedComplete: false };
  const body = JSON.stringify({ items: [event, { ...event, historyId: 2 }], limit: 2 })
    .replace('"historyId":2', '"historyId":9223372036854775807');
  const fetch = vi.fn().mockResolvedValue(new Response(body));
  vi.stubGlobal("fetch", fetch);
  const { data } = await listHistory("100", "a+b/=");
  expect(fetch.mock.calls[0][0]).toBe("/api/v1/projects/100/versions?marker=a%2Bb%2F%3D");
  expect(data.items.map(item => item.historyId)).toEqual(["1", "9223372036854775807"]);
});

it("reads the selected event and keeps its missing assets, unknown metrics, and recorded zero", async () => {
  const fetch = vi.fn().mockResolvedValue(Response.json({
    projectId: 100,
    event: { historyId: 300, versionId: "a".repeat(64), reason: "first_seen", observedAt: "2026-12-02T00:00:00Z", observedComplete: false },
    metrics: { observedAt: "2026-12-02T00:00:00Z", loves: 0 },
    missingAssets: [{ md5ext: "old.wav", reason: "missing" }],
  }));
  vi.stubGlobal("fetch", fetch);
  const { data } = await getHistory("100", "300");
  expect(fetch.mock.calls[0][0]).toBe("/api/v1/projects/100/history/300");
  expect(data.metrics?.loves).toBe("0");
  expect(data.metrics?.views).toBeUndefined();
  expect(data.attributes).toBeUndefined();
  expect(data.missingAssets).toEqual([{ md5ext: "old.wav", reason: "missing" }]);
});

it("keeps legacy completeness and missing assets unknown", async () => {
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({
    projectId: 100, event: { historyId: 4, versionId: "a".repeat(64), reason: "first_seen", observedAt: "2026-12-02T00:00:00Z", observedComplete: null },
    missingAssets: null,
  })));
  const { data } = await getHistory("100", "4");
  expect(data.event.observedComplete).toBeNull();
  expect(data.missingAssets).toBeNull();
});

it("passes the selected history ID to the version detail and incomplete export requests", async () => {
  const versionId = "a".repeat(64);
  const fetch = vi.fn()
    .mockResolvedValueOnce(Response.json({
      version: {
        versionId, format: "scratch3_json", byteSize: 12, firstObservedAt: "2026-12-02T00:00:00Z",
        assetCount: 0, missingAssetCount: 0, complete: true,
      },
      assets: [],
    }))
    .mockResolvedValueOnce(new Response("zip fixture", { headers: { "Content-Type": "application/zip" } }));
  vi.stubGlobal("fetch", fetch);
  const { signal } = new AbortController();
  await getVersionAssets("100", versionId, signal, "7");
  await getVersionExport("100", versionId, true, signal, "7");
  const path = `/api/v1/projects/100/versions/${versionId}`;
  expect(fetch.mock.calls.map(([url]) => url)).toEqual([
    `${path}?historyId=7`,
    `${path}/export?allowIncomplete=true&historyId=7`,
  ]);
});
