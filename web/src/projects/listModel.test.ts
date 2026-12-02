import { afterEach, expect, it, vi } from "vitest";
import type { ProjectListItem, ProjectVersion } from "./api";
import { listUrl, loadMarkerAnchor, loadProjectCatalog, readListState, selectProjectPage } from "./listModel";

afterEach(() => vi.unstubAllGlobals());

const complete: ProjectVersion = {
  versionId: "a".repeat(64), format: "scratch3_json", byteSize: "12", firstObservedAt: "2026-12-02T00:00:00Z",
  assetCount: 1, missingAssetCount: 0, complete: true,
};

function project(id: string, fields: Partial<ProjectListItem> = {}): ProjectListItem {
  return { projectId: id, versionCount: "0", status: "active", ...fields };
}

it("keeps view and filters in links, and drops stale cursors on filter changes", () => {
  const state = readListState("?q=%E7%8C%AB&status=active&marker=a%2Bb%2Fc%3D");
  expect(readListState(listUrl(state, { view: "table" }).slice(1))).toEqual({ ...state, view: "table" });
  expect(listUrl(state, { source: "partial" })).toBe("/?q=%E7%8C%AB&status=active&source=partial");
  expect(listUrl(state, { page: 2 })).toBe("/?q=%E7%8C%AB&status=active&page=2");
  expect(listUrl(readListState("?page=3&view=table"), { sort: "observed" })).toBe("/?sort=observed&view=table");
});

it("traverses every opaque cursor for the search before deriving global results", async () => {
  const response = (items: ProjectListItem[], nextMarker?: string) =>
    Response.json({ items, nextMarker }, { headers: { "X-Rescratch-Data-Source": "fixture" } });
  const fetch = vi.fn()
    .mockResolvedValueOnce(response([project("1")], "a+b/c="))
    .mockResolvedValueOnce(response([project("2")]));
  vi.stubGlobal("fetch", fetch);
  const { signal } = new AbortController();
  const catalog = await loadProjectCatalog("Game", signal);
  expect(catalog.items.map(item => item.projectId)).toEqual(["1", "2"]);
  expect(catalog.source).toBe("fixture");
  expect(fetch.mock.calls.map(([url, options]) => [url, options.signal])).toEqual([
    ["/api/v1/projects?q=Game&limit=200", signal],
    ["/api/v1/projects?q=Game&limit=200&marker=a%2Bb%2Fc%3D", signal],
  ]);
});

it("rejects repeated cursors and stops on cancellation", async () => {
  const fetch = vi.fn(() => Promise.resolve(Response.json({ items: [], nextMarker: "loop" })));
  vi.stubGlobal("fetch", fetch);
  await expect(loadProjectCatalog("")).rejects.toThrow("重复");
  expect(fetch).toHaveBeenCalledTimes(2);
  await expect(loadProjectCatalog("", AbortSignal.abort())).rejects.toMatchObject({ name: "AbortError" });
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("counts each facet under the opposite filter and retains zero counts", () => {
  const catalog = [
    project("1", { currentVersion: complete }),
    project("2", { currentVersion: { ...complete, complete: false, missingAssetCount: 1 } }),
    project("3", { status: "gone", currentVersion: complete }),
    project("4", { status: "error" }),
  ];
  const result = selectProjectPage(catalog, readListState("?status=active&source=complete"));
  expect(result.items.map(item => item.projectId)).toEqual(["1"]);
  expect(result.total).toBe(1);
  expect(result.statusCounts).toEqual({ "": 2, active: 1, gone: 1, error: 0 });
  expect(result.sourceCounts).toEqual({ "": 2, complete: 1, partial: 1, unarchived: 0 });
});

it("sorts all pages before slicing, missing dates last, with exact int64 ID ordering", () => {
  const earlier = "9007199254740992";
  const later = "9007199254740993";
  const items = Array.from({ length: 20 }, (_, i) => project(String(i + 1)));
  const catalog = [...items, project(later, { lastObservedAt: "2026-12-02T09:30:00+08:00" }),
    project(earlier, { lastObservedAt: "2026-12-02T02:00:00Z" })];
  const recent = selectProjectPage(catalog, readListState("?sort=observed"));
  expect(recent.items.slice(0, 3).map(item => item.projectId)).toEqual([earlier, later, "1"]);
  const byId = selectProjectPage(catalog, readListState("?page=99"));
  expect(byId.items.map(item => item.projectId)).toEqual([earlier, later]);
  expect([byId.page, byId.pageCount, byId.total]).toEqual([2, 2, 22]);
});

it("resolves legacy cursors through the API with their original q and status", async () => {
  const catalog = Array.from({ length: 25 }, (_, i) => project(String(i + 1)));
  const fetch = vi.fn().mockResolvedValue(Response.json({ items: [catalog[20]] }));
  vi.stubGlobal("fetch", fetch);
  const state = readListState("?q=Game&status=active&marker=a%2Bb");
  const anchor = await loadMarkerAnchor(state);
  expect(fetch.mock.calls[0][0]).toBe("/api/v1/projects?q=Game&status=active&limit=1&marker=a%2Bb");
  const page = selectProjectPage(catalog, state, anchor);
  expect(page.page).toBe(2);
  expect(page.items).toEqual(catalog.slice(20));
  // A cursor can land inside a numbered page after the archive changes.
  expect(selectProjectPage(catalog, state, "19").items).toEqual(catalog.slice(18, 20));
  expect(selectProjectPage(catalog, state, null).items).toEqual([]);
});
