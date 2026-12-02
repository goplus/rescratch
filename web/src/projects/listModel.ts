import { listProjects, type ProjectListItem, type ProjectStatus } from "./api";

export interface ListState {
  q: string;
  status: "" | ProjectStatus;
  source: "" | "complete" | "partial" | "unarchived";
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
    source: source === "complete" || source === "partial" || source === "unarchived" ? source : "",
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
  } else if (changes.page !== undefined) {
    next.marker = "";
  }
  const params = new URLSearchParams();
  if (next.q) params.set("q", next.q);
  if (next.status) params.set("status", next.status);
  if (next.source) params.set("source", next.source);
  if (next.sort !== "id") params.set("sort", next.sort);
  if (next.view !== "gallery") params.set("view", next.view);
  if (next.marker) params.set("marker", next.marker);
  else if (next.page > 1) params.set("page", String(next.page));
  return params.size ? `/?${params}` : "/";
}

// The server exposes only ID-ordered cursor pages. Read all search matches
// before calculating counts or sorting by observation time.
export async function loadProjectCatalog(q: string, signal?: AbortSignal) {
  const items: ProjectListItem[] = [];
  const seenMarkers = new Set<string>();
  let marker: string | undefined;
  for (;;) {
    signal?.throwIfAborted();
    const { data, source } = await listProjects({ q, limit: 200, marker }, signal);
    items.push(...data.items);
    marker = data.nextMarker;
    if (!marker) return { items, source };
    if (seenMarkers.has(marker)) throw new Error("作品列表返回了重复的分页游标。");
    seenMarkers.add(marker);
  }
}

// Older links contain a cursor bound to both q and status. Have the API
// validate it and resolve the next ID without decoding its opaque contents.
export async function loadMarkerAnchor(state: ListState, signal?: AbortSignal) {
  if (!state.marker) return null;
  const { data } = await listProjects({ q: state.q, status: state.status, marker: state.marker, limit: 1 }, signal);
  return data.items[0]?.projectId ?? null;
}

const pageSize = 20;

function compareIds(a: ProjectListItem, b: ProjectListItem) {
  // Positive int64 IDs arrive as decimal strings, including IDs above 2^53.
  return a.projectId.length - b.projectId.length || a.projectId.localeCompare(b.projectId);
}

function observedTime(project: ProjectListItem) {
  const time = Date.parse(project.lastObservedAt ?? "");
  return Number.isNaN(time) ? -Infinity : time;
}

export function selectProjectPage(catalog: ProjectListItem[], state: ListState, markerAnchor?: string | null) {
  const statusCounts = { "": 0, active: 0, gone: 0, error: 0 };
  const sourceCounts = { "": 0, complete: 0, partial: 0, unarchived: 0 };
  const matches = catalog.filter(project => {
    const source = !project.currentVersion ? "unarchived" : project.currentVersion.complete ? "complete" : "partial";
    const matchesStatus = !state.status || project.status === state.status;
    const matchesSource = !state.source || source === state.source;
    if (matchesStatus) {
      sourceCounts[source]++;
      sourceCounts[""]++;
    }
    if (matchesSource) {
      statusCounts[project.status]++;
      statusCounts[""]++;
    }
    return matchesStatus && matchesSource;
  });
  if (state.sort === "observed") {
    matches.sort((a, b) => observedTime(b) - observedTime(a) || compareIds(a, b));
  } else {
    matches.sort(compareIds);
  }
  const total = matches.length;
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  let page = Math.min(state.page, pageCount);
  let start = (page - 1) * pageSize;
  if (state.marker && markerAnchor !== undefined) {
    const anchorIndex = matches.findIndex(project => project.projectId === markerAnchor);
    start = anchorIndex >= 0 ? anchorIndex : total;
    page = Math.min(pageCount, Math.floor(start / pageSize) + 1);
  }
  return { items: matches.slice(start, page * pageSize), total, page, pageCount, statusCounts, sourceCounts };
}
