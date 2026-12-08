import { useEffect, useState, type MouseEvent, type ReactNode } from "react";
import { QueryClient, QueryClientProvider, useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { SidebarTrigger } from "../components/ui/sidebar";
import { ApiError } from "../projects/api";
import { collectionApi, type CollectionRun, type FailedResult } from "./api";
import "./collection.css";

const statusPath = "/collection-status";
const runPath = (id: string) => `${statusPath}/runs/${id}`;
const runStates = { running: "采集中", succeeded: "已结束", failed: "轮次失败", cancelled: "已取消" };
const phases: Partial<Record<string, string>> = {
  checking: "检查", downloading: "下载", uploading: "上传", publishing: "发布",
};
const number = new Intl.NumberFormat("zh-CN");
const utc = new Intl.DateTimeFormat("sv-SE", {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "UTC",
});

function formatCount(value: string | bigint) {
  return number.format(BigInt(value));
}

function Time({ value }: { value: string }) {
  return <time dateTime={value}>{utc.format(new Date(value))} UTC</time>;
}

function StatusLink({ href, navigate, children }: {
  href: string;
  navigate: (href: string) => void;
  children: ReactNode;
}) {
  function follow(event: MouseEvent<HTMLAnchorElement>) {
    if (event.defaultPrevented || event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    event.preventDefault();
    navigate(href);
  }
  return <a href={href} onClick={follow}>{children}</a>;
}

export function CollectionStatus({ runId, navigate }: { runId?: string; navigate: (href: string) => void }) {
  const [queries] = useState(() => new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false, refetchOnReconnect: false } },
  }));
  useEffect(() => () => queries.clear(), [queries]);

  return (
    <>
      <header className="detail-nav-row">
        <SidebarTrigger />
        <nav className="collection-breadcrumb" aria-label="面包屑">
          {runId ? <><StatusLink href={statusPath} navigate={navigate}>采集状态</StatusLink><span aria-hidden="true">/</span><span aria-current="page">轮次详情</span></>
            : <span aria-current="page">采集状态</span>}
        </nav>
      </header>
      <main id="main-content" className="detail-content collection-page" tabIndex={-1}>
        <h1>{runId ? "采集轮次" : "采集状态"}</h1>
        <QueryClientProvider client={queries}>
          <Reports runId={runId} navigate={navigate} />
        </QueryClientProvider>
      </main>
    </>
  );
}

function Reports({ runId, navigate }: {
  runId?: string;
  navigate: (href: string) => void;
}) {
  const client = useQueryClient();
  const summaryKey = ["collection-summary", runId ?? null];
  const failuresKey = ["collection-failures", runId ?? null];
  const summary = useQuery({
    queryKey: summaryKey,
    queryFn: async ({ signal }) => ({
      run: runId ? (await collectionApi.run(runId, signal)).data : (await collectionApi.latest(signal)).data.items[0],
    }),
  });
  const failures = useInfiniteQuery({
    queryKey: failuresKey,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => collectionApi.failures(pageParam, signal, runId),
    getNextPageParam: last => last.nextMarker,
  });
  const first = failures.data?.pages[0];
  const window = first?.window;
  const items = failures.data?.pages.flatMap(page => page.items) ?? [];
  const authError = [summary.error, failures.error].find(error => error instanceof ApiError && (error.status === 401 || error.status === 403));
  const resetFailures = () => void client.resetQueries({ queryKey: failuresKey, exact: true });

  if (authError) return <StatusError error={authError} />;

  return (
    <>
      <section aria-labelledby="collection-summary">
        <div className="collection-heading">
          <h2 id="collection-summary">{runId ? "轮次进度" : "最新轮次"}</h2>
          <Button variant="outline" size="sm" disabled={summary.isFetching || failures.isFetching} onClick={() => {
            void summary.refetch();
            resetFailures();
          }}>刷新</Button>
        </div>
        {summary.error ? <StatusError error={summary.error} retry={() => void summary.refetch()} />
          : summary.isPending ? <p role="status">正在读取轮次…</p>
          : summary.data?.run ? <RunSummary run={summary.data.run} navigate={navigate} showLink={!runId} />
          : <p className="empty-note">暂无采集轮次</p>}
      </section>
      <section aria-labelledby="collection-failures">
        <h2 id="collection-failures">{runId ? "本轮失败明细" : "最近失败"}</h2>
        {failures.isPending && <p role="status">正在读取失败明细…</p>}
        {!failures.error || failures.isFetchNextPageError ? (
          <>
            {window && <div className="collection-window">
              <p>过去 24 小时失败 <strong>{formatCount(window.counts.failed)}</strong> 次</p>
              <p><Time value={window.from} /> 至 <Time value={window.to} /></p>
            </div>}
            {items.length > 0 && <FailuresTable items={items} navigate={navigate} />}
            {first && !items.length && <p className="empty-note">{runId ? "本轮暂无失败" : "过去 24 小时无失败"}</p>}
          </>
        ) : null}
        {failures.error ? <StatusError error={failures.error} retry={
          failures.error instanceof ApiError && failures.error.code === "INVALID_MARKER" ? resetFailures
            : () => void (failures.isFetchNextPageError ? failures.fetchNextPage() : failures.refetch())
        } /> : failures.hasNextPage && (
          <Button variant="outline" size="sm" className="collection-more" disabled={failures.isFetching} onClick={() => void failures.fetchNextPage()}>
            {failures.isFetchingNextPage ? "正在加载…" : "加载更多"}
          </Button>
        )}
      </section>
    </>
  );
}

function RunSummary({ run, navigate, showLink }: { run: CollectionRun; navigate: (href: string) => void; showLink: boolean }) {
  const total = BigInt(run.configuredProjectCount);
  const finished = BigInt(run.completeCount) + BigInt(run.partialCount) + BigInt(run.inaccessibleCount) + BigInt(run.failedCount);
  const percent = total === 0n ? 0 : Number((finished < total ? finished : total) * 1000n / total) / 10;
  return (
    <div className="collection-run">
      <div className="collection-run-meta">
        <strong>{runStates[run.status]}</strong>
        <code>{run.runId}</code>
      </div>
      <div className="collection-run-meta">
        <span>开始 <Time value={run.startedAt} /></span>
        {run.finishedAt && <span>结束 <Time value={run.finishedAt} /></span>}
      </div>
      <p>已处理 {formatCount(finished)} / {formatCount(total)} 个作品</p>
      <progress max={100} value={percent} aria-label="已处理作品进度" />
      <dl className="collection-counts">
        <div><dt>待处理</dt><dd>{formatCount(run.pendingCount)}</dd></div>
        <div><dt>处理中</dt><dd>{formatCount(run.collectingCount)}</dd></div>
        <div><dt>完整</dt><dd>{formatCount(run.completeCount)}</dd></div>
        <div><dt>部分缺件</dt><dd>{formatCount(run.partialCount)}</dd></div>
        <div><dt>不可访问</dt><dd>{formatCount(run.inaccessibleCount)}</dd></div>
        <div><dt>失败</dt><dd>{showLink
          ? <StatusLink href={runPath(run.runId)} navigate={navigate}>{formatCount(run.failedCount)} <span>查看明细</span></StatusLink>
          : formatCount(run.failedCount)}</dd></div>
      </dl>
    </div>
  );
}

function FailuresTable({ items, navigate }: {
  items: (FailedResult & { runId?: string })[];
  navigate: (href: string) => void;
}) {
  const showRun = items.some(item => item.runId);
  return (
    <Table aria-label={showRun ? "最近失败明细" : "本轮失败明细"}>
      <TableHeader><TableRow>
        <TableHead scope="col">作品 ID</TableHead>
        {showRun && <TableHead scope="col">采集轮次</TableHead>}
        <TableHead scope="col">完成时间</TableHead>
        <TableHead scope="col">阶段</TableHead>
        <TableHead scope="col">尝试次数</TableHead>
        <TableHead scope="col">错误码</TableHead>
      </TableRow></TableHeader>
      <TableBody>{items.map(item => (
        <TableRow key={item.runId ? `${item.runId}/${item.projectId}` : item.projectId}>
          <TableCell><code>{item.projectId}</code></TableCell>
          {item.runId && <TableCell>
            <StatusLink href={runPath(item.runId)} navigate={navigate}><code>{item.runId}</code></StatusLink>
          </TableCell>}
          <TableCell><Time value={item.finishedAt} /></TableCell>
          <TableCell>{item.phase ? phases[item.phase] ?? item.phase : "—"}</TableCell>
          <TableCell>{item.attemptCount}</TableCell>
          <TableCell><code>{item.errorCode || "—"}</code></TableCell>
        </TableRow>
      ))}</TableBody>
    </Table>
  );
}

function StatusError({ error, retry }: { error: Error; retry?: () => void }) {
  const status = error instanceof ApiError ? error.status : undefined;
  const missingRun = status === 404 && error instanceof ApiError && error.code === "COLLECTION_RUN_NOT_FOUND";
  const action = status === 401 || status === 403 || missingRun ? undefined : retry;
  return <p className="banner collection-error" role="alert">
    <span>{status === 401 ? "请登录后查看采集状态。" : status === 403 ? "权限不足。"
      : missingRun ? "采集轮次不存在。" : "采集状态加载失败。"}</span>
    {action && <Button variant="outline" size="sm" onClick={action}>重试</Button>}
  </p>;
}
