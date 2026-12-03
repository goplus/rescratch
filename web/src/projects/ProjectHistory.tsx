import { History } from "lucide-react";
import { Button } from "../components/ui/button";
import type { ProjectVersion } from "./api";
import * as Select from "@radix-ui/react-select";
import { UiIcon } from "../icons";
import { useInfiniteQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError, getHistory, listHistory } from "./api";
import { RequestFailure } from "./presentation";

const historyTime = new Intl.DateTimeFormat("sv-SE", { timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
const reasons = { first_seen: "首次收录", content_changed: "源码变更", content_reverted: "恢复旧版" };
const missingReasons: Record<string, string> = { missing: "缺失", bad_hash: "校验失败", lost: "归档文件丢失" };

type Selection = { projectId: string; historyId?: string; versionId?: string; navigate: (path: string) => void };

export function VersionSelector({ projectId, versionId, historyId, navigate, metadata, currentVersionId }: Selection & { currentVersionId?: string; metadata?: ProjectVersion }) {
  const client = useQueryClient();
  const queryKey = ["project-history", projectId];
  const history = useInfiniteQuery({
    queryKey,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listHistory(projectId, pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });

  function refresh() {
    void client.resetQueries({ queryKey, exact: true });
  }

  if (!history.data) {
    if (history.error) return <RequestFailure error={history.error} retry={() => void history.refetch()} />;
    return <p role="status">正在读取版本历史…</p>;
  }
  const items = [...new Map(history.data.pages.flatMap(page => page.data.items.map(item => [item.historyId,item] as const))).values()];
  const staleMarker = history.error instanceof ApiError && history.error.code === "INVALID_MARKER";
  const base = `/projects/${projectId}/history`;
  const currentEvent = items[0]?.versionId === currentVersionId ? items[0] : undefined;
  const cachedEvent = client.getQueryData<Awaited<ReturnType<typeof getHistory>>>(["project-history-event", projectId, historyId])?.data.event;
  if (cachedEvent && !items.some(item => item.historyId === historyId)) items.push(cachedEvent);
  const selected = historyId ? items.find(item => item.historyId === historyId)
    : versionId ? items.find(item => item.versionId === (metadata?.versionId ?? versionId)) : currentEvent;
  const value = selected ? `event-${selected.historyId}` : versionId ? "source" : "current";
  const sourceLabel = versionId ? `源码版本 · ${versionId.slice(0, 12)}` : "当前版本";
  const label = selected ? historyTime.format(new Date(selected.observedAt)) : historyId ? "采集记录" : sourceLabel;
  const first = items[0];
  if (!history.error && !history.hasNextPage && items.length === 1 && first.reason === "first_seen"
      && metadata?.versionId === first.versionId && (!historyId || historyId === first.historyId)) {
    const recorded = historyTime.format(new Date(first.observedAt));
    return <div className="version-selector">
      <small>1 个版本 · 首次收录于 {recorded}</small>
    </div>;
  }
  return (
    <div className="version-selector">
      <Select.Root value={value} onValueChange={key => {
        if (key !== value) navigate(key === "current" || key === `event-${currentEvent?.historyId}` ? base : `${base}/${key.slice(6)}`);
      }}>
        <Select.Trigger asChild aria-label={`选择版本或采集记录，${label}`}>
          <Button variant="ghost" size="sm" className="version-trigger">
            <History aria-hidden="true" /><span>{label}</span><UiIcon name="chevron" />
          </Button>
        </Select.Trigger>
        <Select.Portal><Select.Content className="list-select-menu" position="popper" align="start" sideOffset={4} collisionPadding={8}>
          <Select.Viewport>
            {!currentEvent && <Select.Item className="list-select-item" value="current"><Select.ItemText>当前版本</Select.ItemText><Select.ItemIndicator>✓</Select.ItemIndicator></Select.Item>}
            {versionId && !selected && <Select.Item className="list-select-item" value="source"><Select.ItemText>{sourceLabel}</Select.ItemText><Select.ItemIndicator>✓</Select.ItemIndicator></Select.Item>}
            {items.length > 0 && <Select.Group>
              <Select.Label className="version-group-label">版本记录</Select.Label>
              {items.map(event => <Select.Item key={event.historyId} className="list-select-item" value={`event-${event.historyId}`}>
                <Select.ItemText>{historyTime.format(new Date(event.observedAt))} <small className="version-reason">{event.historyId === currentEvent?.historyId ? "当前" : reasons[event.reason]}{!event.observedComplete && " · 当时不完整"}</small></Select.ItemText>
                <Select.ItemIndicator>✓</Select.ItemIndicator>
              </Select.Item>)}
            </Select.Group>}
          </Select.Viewport>
        </Select.Content></Select.Portal>
      </Select.Root>
      {history.hasNextPage && <small>已加载 {items.length} 条</small>}
      {staleMarker ? <RefreshNotice refresh={refresh} /> : history.error ? (
        <RequestFailure error={history.error} retry={() => void (history.isFetchNextPageError ? history.fetchNextPage() : history.refetch())} />
      ) : history.hasNextPage && <button type="button" disabled={history.isFetching} onClick={() => void history.fetchNextPage()}>
        {history.isFetchingNextPage ? "正在加载…" : "加载更多"}
      </button>}

    </div>
  );
}

function RefreshNotice({ refresh }: { refresh: () => void }) {
  return <p className="banner" role="alert">历史记录已更新。<button type="button" onClick={refresh}>刷新历史</button></p>;
}

export function HistoryFacts({ snapshot }: { snapshot: Awaited<ReturnType<typeof getHistory>>["data"] }) {
  const { event, missingAssets } = snapshot;
  return <>
      <dl>
        {event.previousVersionId && <div><dt>切换前版本</dt><dd><code title={event.previousVersionId}>{event.previousVersionId.slice(0, 12)}</code></dd></div>}
        <div><dt>当轮缺件</dt><dd>{missingAssets.length ? <ul>{missingAssets.map(asset =>
          <li key={asset.md5ext}><code>{asset.md5ext}</code> · {missingReasons[asset.reason] ?? asset.reason}</li>
        )}</ul> : "无缺件"}</dd></div>
      </dl>
  </>;
}
