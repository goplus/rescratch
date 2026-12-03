import { useState } from "react";
import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError, getHistory, listHistory } from "./api";
import { projectTitle, RequestFailure } from "./presentation";
import { formatDate, metrics } from "./projectDisplay";

const reasons = { first_seen: "首次收录", content_changed: "源码变更", content_reverted: "恢复到旧版本" };
const missingReasons: Record<string, string> = { missing: "缺失", bad_hash: "校验失败", lost: "归档文件丢失" };

export function ProjectHistory({ projectId }: { projectId: string }) {
  const [open, setOpen] = useState(false);
  return (
    <section className="project-history">
      <h2><button type="button" aria-expanded={open} aria-controls="history-list" onClick={() => setOpen(!open)}>
        版本历史 <span aria-hidden="true">{open ? "−" : "+"}</span>
      </button></h2>
      <div id="history-list">{open && <HistoryList projectId={projectId} />}</div>
    </section>
  );
}

function HistoryList({ projectId }: { projectId: string }) {
  const [selected, select] = useState<string>();
  const client = useQueryClient();
  const queryKey = ["project-history", projectId];
  const history = useInfiniteQuery({
    queryKey,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listHistory(projectId, pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });

  function refresh() {
    select(undefined);
    void client.resetQueries({ queryKey, exact: true });
  }

  if (!history.data) {
    if (history.error) return <RequestFailure error={history.error} retry={() => void history.refetch()} />;
    return <p role="status">正在读取版本历史…</p>;
  }
  const items = history.data.pages.flatMap(page => page.data.items);
  const staleMarker = history.error instanceof ApiError && history.error.code === "INVALID_MARKER";
  return (
    <>
      {items.length ? <ol className="history-events" aria-label="版本切换记录">
        {items.map(event => <li key={event.historyId}>
          <button type="button" aria-pressed={selected === event.historyId} onClick={() => select(event.historyId)}>
            <time dateTime={event.observedAt}>{formatDate(event.observedAt)}</time>
            <strong>{reasons[event.reason]}</strong>
            <code title={event.versionId}>{event.versionId.slice(0, 12)}</code>
            <span>{event.observedComplete ? "当时完整" : "当时不完整"}</span>
          </button>
        </li>)}
      </ol> : <p>暂无版本切换记录。</p>}
      {staleMarker ? <RefreshNotice refresh={refresh} /> : history.error ? (
        <RequestFailure error={history.error} retry={() => void (history.isFetchNextPageError ? history.fetchNextPage() : history.refetch())} />
      ) : history.hasNextPage && <button type="button" disabled={history.isFetching} onClick={() => void history.fetchNextPage()}>
        {history.isFetchingNextPage ? "正在加载…" : "加载更多"}
      </button>}
      {selected && <HistoryDetail projectId={projectId} historyId={selected} refresh={refresh} />}
    </>
  );
}

function RefreshNotice({ refresh }: { refresh: () => void }) {
  return <p className="banner" role="alert">历史记录已更新。<button type="button" onClick={refresh}>刷新历史</button></p>;
}

function HistoryDetail({ projectId, historyId, refresh }: { projectId: string; historyId: string; refresh: () => void }) {
  const query = useQuery({
    queryKey: ["project-history-event", projectId, historyId],
    queryFn: ({ signal }) => getHistory(projectId, historyId, signal),
  });
  if (query.isPending) return <p role="status">正在读取历史详情…</p>;
  if (query.isError) {
    if (query.error instanceof ApiError && query.error.code === "HISTORY_NOT_FOUND") return <RefreshNotice refresh={refresh} />;
    return <RequestFailure error={query.error} retry={() => void query.refetch()} />;
  }
  const { attributes, event, metrics: counts, missingAssets } = query.data.data;
  return (
    <section className="history-detail" aria-label="历史事件详情">
      <h3>{projectTitle(attributes?.title)}</h3>
      <p><time dateTime={event.observedAt}>{formatDate(event.observedAt)}</time> · {reasons[event.reason]} · <code>{event.versionId.slice(0, 12)}</code></p>
      <dl>
        <div><dt>当时的介绍</dt><dd>{attributes?.description ?? "未记录"}</dd></div>
        <div><dt>当时的使用说明</dt><dd>{attributes?.instructions ?? "未记录"}</dd></div>
        {metrics.map(([key, label]) => <div key={key}><dt>{label}</dt><dd>{counts?.[key] ?? "未记录"}</dd></div>)}
        <div><dt>评论数</dt><dd>{counts?.comments ?? "未记录"}</dd></div>
        <div><dt>当轮缺件</dt><dd>{missingAssets.length ? <ul>{missingAssets.map(asset =>
          <li key={asset.md5ext}><code>{asset.md5ext}</code> · {missingReasons[asset.reason] ?? asset.reason}</li>
        )}</ul> : "无缺件"}</dd></div>
      </dl>
    </section>
  );
}
