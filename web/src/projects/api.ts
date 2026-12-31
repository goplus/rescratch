import * as v from "valibot";

const status = v.picklist(["active", "gone", "error"]);
const optionalText = v.optional(v.string());
// preserveInt64 converts integer tokens before the schemas inspect them.
const decimal = v.pipe(v.string(), v.regex(/^-?\d+$/));
const optionalDecimal = v.optional(decimal);
const positiveId = v.pipe(v.string(), v.regex(/^[1-9]\d*$/));
const count = v.pipe(v.string(), v.regex(/^\d+$/));
const version = v.object({
  versionId: v.string(),
  format: v.string(),
  byteSize: decimal,
  firstObservedAt: v.string(),
  sourceModifiedAt: optionalText,
  assetCount: v.pipe(v.number(), v.integer()),
  missingAssetCount: v.pipe(v.number(), v.integer()),
  complete: v.boolean(),
  onDemand: v.optional(v.boolean()),
});
const metrics = v.object({
  observedAt: v.string(),
  views: optionalDecimal,
  loves: optionalDecimal,
  favorites: optionalDecimal,
  remixes: optionalDecimal,
  comments: optionalDecimal,
});
const project = {
  projectId: positiveId,
  status,
  title: optionalText,
  authorUsername: optionalText,
  authorId: v.optional(positiveId),
  authorAvatarPath: optionalText,
  thumbnailPath: optionalText,
  currentVersion: v.optional(version),
  lastObservedAt: optionalText,
};
const listItem = v.object({ ...project, versionCount: decimal });
const page = v.object({
  items: v.array(listItem),
  limit: v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(200)),
  nextMarker: optionalText,
});
const detail = v.object({
  ...project,
  description: optionalText,
  instructions: optionalText,
  remixParentId: optionalDecimal,
  remixRootId: optionalDecimal,
  createdAt: optionalText,
  sharedAt: optionalText,
  firstSeenAt: optionalText,
  metrics: v.optional(metrics),
});

export type ProjectStatus = v.InferOutput<typeof status>;
export type ProjectVersion = v.InferOutput<typeof version>;
export type ProjectListItem = v.InferOutput<typeof listItem>;

export interface ProjectFilters {
  q?: string;
  authorId?: string;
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

  readonly source: string | null;
  readonly missingCount?: number;

  constructor(status: number, message: string, code?: string, requestId?: string, source: string | null = null, missingCount?: number) {
    super(message);
    this.name = "ApiError";
    this.missingCount = missingCount;
    this.status = status;
    this.source = source;
    this.code = code;
    this.requestId = requestId;
  }
}

// Go encodes int64 fields as JSON numbers. Use the original decimal token so a
// link copied from a project row still addresses that exact project.
const int64Fields = new Set([
  "projectId", "historyId", "remixParentId", "remixRootId", "byteSize", "versionCount",
  "views", "loves", "favorites", "remixes", "comments",
  "authorId", "userId", "commentId", "projectCount", "collectedCommentCount",
  "configuredProjectCount", "pendingCount", "collectingCount", "completeCount", "partialCount",
  "inaccessibleCount", "failedCount", "complete", "partial", "inaccessible", "failed",
]);

function preserveInt64(key: string, value: unknown, context?: { source?: string }) {
  if (typeof value !== "number" || !int64Fields.has(key)) return value;
  if (context?.source) return context.source;
  if (Number.isSafeInteger(value)) return String(value);
  throw new Error("请更新浏览器以读取完整的 64 位整数。");
}

async function fetchResponse(url: string, accept: string, signal?: AbortSignal) {
  const response = await fetch(url, { signal, headers: { Accept: accept } });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    throw new ApiError(
      response.status,
      typeof error?.message === "string" ? error.message : `HTTP ${response.status}`,
      typeof error?.code === "string" ? error.code : undefined,
      typeof error?.requestId === "string" ? error.requestId : response.headers.get("X-Request-ID") ?? undefined,
      response.headers.get("X-Rescratch-Data-Source"),
      error?.code === "VERSION_INCOMPLETE" && error.details ? Object.keys(error.details).length : undefined,
    );
  }
  return response;
}

export async function request<S extends v.GenericSchema>(url: string, schema: S, signal?: AbortSignal) {
  const response = await fetchResponse(url, "application/json", signal);
  const source = response.headers.get("X-Rescratch-Data-Source");
  const requestId = response.headers.get("X-Request-ID") ?? undefined;
  const body = await response.text();
  const invalid = () => new ApiError(response.status, "查询服务返回的数据格式有误。", undefined, requestId, source);
  let payload: unknown;
  try {
    payload = JSON.parse(body, preserveInt64);
  } catch (error) {
    if (error instanceof SyntaxError) throw invalid();
    throw error;
  }
  const parsed = v.safeParse(schema, payload);
  if (!parsed.success) throw invalid();
  return { data: parsed.output, source };
}

const projectsPath = "/api/v1/projects";

export function listProjects(filters: ProjectFilters, signal?: AbortSignal) {
  const params = new URLSearchParams();
  if (filters.q) params.set("q", filters.q);
  if (filters.status) params.set("status", filters.status);
  if (filters.authorId) params.set("authorId", filters.authorId);
  if (filters.source) params.set("source", filters.source);
  if (filters.sort === "observed") params.set("sort", filters.sort);
  if (filters.limit !== undefined) params.set("limit", String(filters.limit));
  if (filters.marker) params.set("marker", filters.marker);
  const url = params.size ? `${projectsPath}?${params}` : projectsPath;
  return request(url, page, signal);
}

export function getProject(projectId: string, signal?: AbortSignal) {
  return request(`${projectsPath}/${encodeURIComponent(projectId)}`, detail, signal);
}

const userIdentity = v.object({ userId: positiveId, username: v.string(), avatarPath: optionalText });
const author = v.object({ ...userIdentity.entries, projectCount: count });
const authors = v.object({ ...page.entries, items: v.array(author) });

const rootComment = v.object({
  commentId: positiveId,
  author: userIdentity,
  content: v.string(),
  createdAt: v.pipe(v.string(), v.isoTimestamp()),
  isProjectAuthor: v.boolean(),
});
const commentPage = v.object({
  ...page.entries,
  items: v.array(rootComment),
  collectedCommentCount: v.optional(count),
});

export type RootComment = v.InferOutput<typeof rootComment>;

export function listAuthors(marker?: string, signal?: AbortSignal) {
  return request(`/api/v1/users?${pageQuery(marker)}`, authors, signal);
}

export function getUser(userId: string, signal?: AbortSignal) {
  return request(`/api/v1/users/${encodeURIComponent(userId)}`, author, signal);
}

function pageQuery(marker?: string) {
  const params = new URLSearchParams({ limit: "20" });
  if (marker) params.set("marker", marker);
  return params;
}

export function listComments(projectId: string, marker?: string, signal?: AbortSignal) {
  return request(`${projectsPath}/${encodeURIComponent(projectId)}/comments?${pageQuery(marker)}`, commentPage, signal);
}

const trendPoint = v.object({
  date: v.pipe(v.string(), v.isoDate()),
  sampledAt: v.nullable(v.pipe(v.string(), v.isoTimestamp())),
  loves: v.nullable(count), favorites: v.nullable(count), views: v.nullable(count),
});
export type TrendPoint = v.InferOutput<typeof trendPoint>;
export type TrendDays = 7 | 30 | 90;

export function getTrends(projectId: string, days: TrendDays, signal?: AbortSignal) {
  return request(`${projectsPath}/${encodeURIComponent(projectId)}/trends?days=${days}`, v.object({
    projectId: positiveId, days: v.literal(days), timeZone: v.literal("Asia/Shanghai"),
    points: v.pipe(v.array(trendPoint), v.length(days)),
  }), signal);
}

const historyEvent = v.object({
  historyId: project.projectId,
  versionId: v.string(),
  observedAt: v.string(),
  previousVersionId: optionalText,
  sourceModifiedAt: optionalText,
  reason: v.picklist(["first_seen", "content_changed", "content_reverted", "source"]),
  observedComplete: v.nullable(v.boolean()),
});
const historyPage = v.object({ ...page.entries, items: v.array(historyEvent) });
const historyDetail = v.object({
  projectId: project.projectId,
  event: historyEvent,
  attributes: v.optional(v.object({ thumbnailPath: optionalText, title: optionalText, description: optionalText, instructions: optionalText })),
  metrics: v.optional(metrics),
  missingAssets: v.nullable(v.array(v.object({ md5ext: v.string(), reason: v.string() }))),
});

export function listHistory(projectId: string, marker?: string, signal?: AbortSignal) {
  const query = marker ? `?${new URLSearchParams({ marker })}` : "";
  return request(`${projectsPath}/${encodeURIComponent(projectId)}/versions${query}`, historyPage, signal);
}

export function getHistory(projectId: string, historyId: string, signal?: AbortSignal) {
  return request(`${projectsPath}/${encodeURIComponent(projectId)}/history/${encodeURIComponent(historyId)}`, historyDetail, signal);
}

const versionAssets = v.object({
  version,
  assets: v.array(v.object({
    md5ext: v.string(),
    status: v.picklist(["ok", "on_demand", "missing", "bad_hash", "lost"]),
    contentType: optionalText,
    downloadPath: optionalText,
    byteSize: optionalDecimal,
  })),
});

export function versionHistoryQuery(historyId?: string) {
  return historyId ? `?historyId=${encodeURIComponent(historyId)}` : "";
}

export function getVersionAssets(projectId: string, versionId: string, signal?: AbortSignal, historyId?: string) {
  return request(`${projectsPath}/${encodeURIComponent(projectId)}/versions/${encodeURIComponent(versionId)}${versionHistoryQuery(historyId)}`, versionAssets, signal);
}

export type ExportExtension = "zip" | "sb" | "sb2" | "sb3";

export function nativeExtension(format: string): ExportExtension | undefined {
  switch (format) {
    case "scratch3_json": return "sb3";
    case "scratch2_json":
    case "sb2_zip": return "sb2";
    case "scratch1_binary": return "sb";
  }
}

export async function getVersionExport(projectId: string, versionId: string, extension: ExportExtension, allowIncomplete: boolean, signal: AbortSignal, historyId?: string) {
  const path = `${projectsPath}/${encodeURIComponent(projectId)}/versions/${encodeURIComponent(versionId)}/export`;
  const params = new URLSearchParams();
  if (extension !== "zip") params.set("format", "scratch");
  if (allowIncomplete) params.set("allowIncomplete", "true");
  if (historyId) params.set("historyId", historyId);
  const mime = extension === "sb" ? "application/octet-stream" : "application/zip";
  const response = await fetchResponse(params.size ? `${path}?${params}` : path, mime, signal);
  if (response.headers.get("Content-Type")?.split(";")[0].trim().toLowerCase() !== mime) {
    throw new Error("导出文件类型不匹配。");
  }
  return response.blob();
}
