export type ProjectStatus = "active" | "gone" | "error";

export interface ProjectVersion {
  versionId: string;
  format: string;
  byteSize: string;
  firstObservedAt: string;
  sourceModifiedAt?: string;
  assetCount: number;
  missingAssetCount: number;
  complete: boolean;
}

export interface ProjectMetrics {
  observedAt: string;
  views?: string;
  loves?: string;
  favorites?: string;
  remixes?: string;
  comments?: string;
}

interface Project {
  projectId: string;
  status: ProjectStatus;
  title?: string;
  authorUsername?: string;
  currentVersion?: ProjectVersion;
  lastObservedAt?: string;
}

export interface ProjectListItem extends Project {
  versionCount: string;
}

export interface ProjectDetail extends Project {
  description?: string;
  instructions?: string;
  remixParentId?: string;
  remixRootId?: string;
  createdAt?: string;
  sharedAt?: string;
  firstSeenAt?: string;
  metrics?: ProjectMetrics;
}

export interface ProjectPage {
  items: ProjectListItem[];
  limit: number;
  nextMarker?: string;
}

export interface ProjectFilters {
  q?: string;
  status?: ProjectStatus | "";
  source?: string;
  sort?: "id" | "observed";
  limit?: number;
  marker?: string;
}

export class ApiError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly requestId?: string;

  constructor(status: number, message: string, code?: string, requestId?: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.requestId = requestId;
  }
}

// Go encodes int64 fields as JSON numbers. Use the original decimal token so a
// link copied from a project row still addresses that exact project.
const int64Fields = new Set([
  "projectId", "remixParentId", "remixRootId", "byteSize", "versionCount",
  "views", "loves", "favorites", "remixes", "comments",
]);

function preserveInt64(key: string, value: unknown, context?: { source?: string }) {
  if (typeof value !== "number" || !int64Fields.has(key)) return value;
  if (context?.source) return context.source;
  if (Number.isSafeInteger(value)) return String(value);
  throw new Error("请更新浏览器以读取完整的 64 位整数。");
}

async function request<T>(url: string, signal?: AbortSignal) {
  const response = await fetch(url, { signal, headers: { Accept: "application/json" } });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new ApiError(
      response.status,
      error?.message ?? `HTTP ${response.status}`,
      error?.code,
      error?.requestId ?? response.headers.get("X-Request-ID") ?? undefined,
    );
  }
  const data = JSON.parse(await response.text(), preserveInt64) as T;
  return { data, source: response.headers.get("X-Rescratch-Data-Source") };
}

const projectsPath = "/api/v1/projects";

export function listProjects(filters: ProjectFilters, signal?: AbortSignal) {
  const params = new URLSearchParams();
  if (filters.q) params.set("q", filters.q);
  if (filters.status) params.set("status", filters.status);
  if (filters.source) params.set("source", filters.source);
  if (filters.sort === "observed") params.set("sort", filters.sort);
  if (filters.limit !== undefined) params.set("limit", String(filters.limit));
  if (filters.marker) params.set("marker", filters.marker);
  const url = params.size ? `${projectsPath}?${params}` : projectsPath;
  return request<ProjectPage>(url, signal);
}

export function getProject(projectId: string, signal?: AbortSignal) {
  return request<ProjectDetail>(`${projectsPath}/${encodeURIComponent(projectId)}`, signal);
}
