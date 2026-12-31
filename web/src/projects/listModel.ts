import { listProjects, type ProjectStatus } from "./api";

export interface ListState {
  q: string;
  status: "" | ProjectStatus;
  source: "" | "complete" | "on_demand" | "partial" | "unarchived";
  sort: "id" | "observed";
  view: "gallery" | "table";
  page: number;
  marker: string;
}

export function readListState(search: string): ListState {
  const params = new URLSearchParams(search);
  const status = params.get("status");
  const source = params.get("source");
  const page = Number(params.get("page"));
  return {
    q: (params.get("q") ?? "").trim(),
    status: status === "active" || status === "gone" || status === "error" ? status : "",
    source: source === "complete" || source === "on_demand" || source === "partial" || source === "unarchived" ? source : "",
    sort: params.get("sort") === "observed" ? "observed" : "id",
    view: params.get("view") === "table" ? "table" : "gallery",
    page: Number.isSafeInteger(page) && page > 0 ? page : 1,
    marker: params.get("marker") ?? "",
  };
}

export function listUrl(state: ListState, changes: Partial<ListState> = {}) {
  const next = { ...state, ...changes };
  next.q = next.q.trim();
  if (next.q !== state.q || next.status !== state.status || next.source !== state.source || next.sort !== state.sort) {
    next.page = 1;
    next.marker = "";
  } else if (changes.page !== undefined && changes.marker === undefined) {
    next.marker = "";
  }
  const params = new URLSearchParams();
  if (next.q) params.set("q", next.q);
  if (next.status) params.set("status", next.status);
  if (next.source) params.set("source", next.source);
  if (next.sort !== "id") params.set("sort", next.sort);
  if (next.view !== "gallery") params.set("view", next.view);
  if (next.marker) params.set("marker", next.marker);
  if (next.page > 1) params.set("page", String(next.page));
  return params.size ? `/?${params}` : "/";
}

export const projectPageSize = 8;

export const maxLegacyPage = 10;
export class MissingPageCursor extends Error {}

// 旧页码链接没有游标时逐页定位。普通翻页直接使用服务返回的游标。
export async function loadProjectPage(state: ListState, signal?: AbortSignal) {
  const { q, status, source, sort } = state;
  if (!state.marker && state.page > maxLegacyPage) throw new MissingPageCursor("此页码链接缺少游标，请从首页重新翻页。");
  let marker = state.marker;
  let previousMarker: string | undefined;
  let page = marker ? state.page : 1;
  for (;;) {
    const result = await listProjects({ q, status, source, sort, marker, limit: projectPageSize }, signal);
    if (page >= state.page || !result.data.nextMarker) return { ...result, page, marker, previousMarker };
    previousMarker = marker;
    marker = result.data.nextMarker;
    page++;
  }
}
