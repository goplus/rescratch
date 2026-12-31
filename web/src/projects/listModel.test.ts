import { afterEach, expect, it, vi } from "vitest";
import { listUrl, loadProjectPage, readListState } from "./listModel";

afterEach(() => vi.unstubAllGlobals());

function mockPages(...markers: (string | undefined)[]) {
  const fetch = vi.fn();
  for (const nextMarker of markers) {
    fetch.mockResolvedValueOnce(Response.json({ items: [], limit: 8, nextMarker }));
  }
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

it("loads only the visible page even when more pages are available", async () => {
  const fetch = mockPages("next");
  const state = readListState("?q=Game&status=active&source=partial&sort=observed");
  const { signal } = new AbortController();
  const result = await loadProjectPage(state, signal);
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0][0]).toBe("/api/v1/projects?q=Game&status=active&source=partial&sort=observed&limit=8");
  expect(fetch.mock.calls[0][1].signal).toBe(signal);
  expect(result.data.nextMarker).toBe("next");
});

it("opens a shared page directly and resets its cursor when a filter changes", async () => {
  const state = readListState("?status=gone");
  const next = readListState(listUrl(state, { page: 2, marker: "a+b" }).slice(1));
  const fetch = mockPages(undefined);
  expect((await loadProjectPage(next)).page).toBe(2);
  expect(fetch.mock.calls[0][0]).toContain("marker=a%2Bb");
  expect(listUrl(next, { source: "unarchived" })).toBe("/?status=gone&source=unarchived");
  expect(readListState(listUrl(next, { view: "table" }).slice(1))).toEqual({ ...next, view: "table" });
});

it("locates legacy page-number links and stops at the last available page", async () => {
  const fetch = mockPages("next", undefined);
  expect((await loadProjectPage(readListState("?page=9"))).page).toBe(2);
  expect(fetch.mock.calls[1][0]).toContain("marker=next");
});

it("rejects distant page numbers without crawling and opens marked pages directly", async () => {
  const fetch = mockPages(undefined);
  await expect(loadProjectPage(readListState("?page=999999"))).rejects.toThrow("缺少游标");
  expect(fetch).not.toHaveBeenCalled();
  await loadProjectPage(readListState("?page=999999&marker=known"));
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("preserves the on-demand source filter", async () => {
  const fetch = mockPages(undefined);
  const state = readListState("?source=on_demand");
  await loadProjectPage(state);
  expect(fetch.mock.calls[0][0]).toContain("source=on_demand");
});
