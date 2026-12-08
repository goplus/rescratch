import * as v from "valibot";
import { request } from "../projects/api";

const count = v.pipe(v.string(), v.regex(/^\d+$/));
const dateTime = v.pipe(v.string(), v.check(value => Number.isFinite(Date.parse(value))));
const projectId = v.pipe(v.string(), v.regex(/^[1-9]\d*$/));
const runId = v.pipe(v.string(), v.regex(/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/));
const limit = v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(200));
const nextMarker = v.optional(v.string());

const run = v.object({
  runId,
  status: v.picklist(["running", "succeeded", "failed", "cancelled"]),
  startedAt: dateTime,
  finishedAt: v.optional(dateTime),
  configuredProjectCount: count,
  pendingCount: count,
  collectingCount: count,
  completeCount: count,
  partialCount: count,
  inaccessibleCount: count,
  failedCount: count,
});

const result = v.object({
  projectId,
  status: v.literal("failed"),
  phase: v.nullable(v.string()),
  attemptCount: v.pipe(v.number(), v.integer(), v.minValue(0)),
  finishedAt: dateTime,
  errorCode: v.optional(v.string()),
});

const recentResults = v.object({
  from: dateTime,
  to: dateTime,
  counts: v.object({ complete: count, partial: count, inaccessible: count, failed: count }),
  items: v.array(v.object({ ...result.entries, runId })),
  limit,
  nextMarker,
});

const runList = v.object({ items: v.array(run), limit, nextMarker });
const runResults = v.object({ items: v.array(result), limit, nextMarker });
const archiveKind = v.picklist(["first_archive", "new_version"]);
const archiveEvents = v.object({
  from: v.nullable(dateTime),
  to: dateTime,
  items: v.array(v.object({
    kind: archiveKind,
    projectId,
    versionId: v.pipe(v.string(), v.regex(/^[0-9a-f]{64}$/)),
    publishedAt: dateTime,
    collectionStatus: v.picklist(["complete", "partial", "failed"]),
  })),
  limit,
  nextMarker,
});

export type ArchiveKind = v.InferOutput<typeof archiveKind>;

const prefix = "/api/v1";

export type CollectionRun = v.InferOutput<typeof run>;
export type FailedResult = v.InferOutput<typeof result>;

const submissionStatus = v.picklist(["submitting", "accepted", "failed", "unknown"]);
const submission = v.object({
  clientRequestId: v.string(),
  status: submissionStatus,
  runId: v.nullable(runId),
  attemptCount: v.pipe(v.number(), v.integer(), v.minValue(1)),
  startedAt: dateTime,
  updatedAt: dateTime,
  errorCode: v.nullable(v.string()),
});
const submissionsPage = v.object({
  items: v.array(submission),
  limit,
  nextMarker,
  from: v.nullable(dateTime),
  to: dateTime,
});
export type Submission = v.InferOutput<typeof submission>;
export type SubmissionStatus = v.InferOutput<typeof submissionStatus>;

export async function listScheduleSubmissions(token: string, size: number, status: SubmissionStatus | "",
  marker: string | null, signal: AbortSignal) {
  const params = new URLSearchParams({ limit: String(size) });
  if (status) params.set("status", status);
  if (marker) params.set("marker", marker);
  const { data } = await request(`${prefix}/admin/schedule/submissions?${params}`, submissionsPage, signal, `Bearer ${token}`);
  return data;
}

type RecentWindow = Omit<v.InferOutput<typeof recentResults>, "items" | "limit" | "nextMarker">;
type FailurePage = {
  items: (FailedResult & { runId?: string })[];
  nextMarker?: string;
  window?: RecentWindow;
};

export const collectionApi = {
  archiveEvents: async (kind: ArchiveKind, marker: string | undefined, to: string | undefined, signal: AbortSignal) => {
    const params = new URLSearchParams({ kind, limit: "15" });
    if (marker) params.set("marker", marker);
    if (to) params.set("to", to);
    const { data } = await request(`${prefix}/archive-events?${params}`, archiveEvents, signal);
    return data;
  },
  latest: (signal: AbortSignal) => request(`${prefix}/collection-runs?limit=1`, runList, signal),
  run: (id: string, signal: AbortSignal) =>
    request(`${prefix}/collection-runs/${encodeURIComponent(id)}`, run, signal),
  failures: async (marker: string | undefined, signal: AbortSignal, id?: string): Promise<FailurePage> => {
    const params = new URLSearchParams({ status: "failed" });
    if (marker) params.set("marker", marker);
    if (id) {
      const { data } = await request(`${prefix}/collection-runs/${encodeURIComponent(id)}/results?${params}`, runResults, signal);
      return data;
    }
    const { data } = await request(`${prefix}/collection-results?${params}`, recentResults, signal);
    const { items, nextMarker, from, to, counts } = data;
    return { items, nextMarker, window: { from, to, counts } };
  },
};
