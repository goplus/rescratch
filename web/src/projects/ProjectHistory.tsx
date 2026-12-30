import { History } from "lucide-react";
import { Button } from "../components/ui/button";
import { Select } from "radix-ui";
import { UiIcon } from "../icons";
import { useInfiniteQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError, type getHistory, listHistory } from "./api";
import { RequestFailure } from "./presentation";

const historyTime = new Intl.DateTimeFormat("sv-SE", { timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
const reasons = { first_seen: "首次收录", content_changed: "源码变更", content_reverted: "恢复旧版", source: "源码归档" };
const missingReasons: Record<string, string> = { missing: "缺失", bad_hash: "校验失败", lost: "归档文件丢失" };

export function useProjectHistory(projectId: string, enabled: boolean) {
  const client = useQueryClient();
  const queryKey = ["project-history", projectId];
  const query = useInfiniteQuery({
    queryKey,
    enabled,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => listHistory(projectId, pageParam, signal),
    getNextPageParam: last => last.data.nextMarker,
  });
  return {
    query,
    latestEvent: query.data?.pages[0]?.data.items[0],
    refresh: () => void client.resetQueries({ queryKey, exact: true }),
  };
}

type Snapshot = Awaited<ReturnType<typeof getHistory>>["data"];

interface VersionSelectorProps {
  history: ReturnType<typeof useProjectHistory>;
  currentVersionId?: string;
  historyId?: string;
  versionId?: string;
  selectedEvent?: Snapshot["event"];
  onSelect: (historyId?: string) => void;
}

export function VersionSelector({
  history, currentVersionId, historyId, versionId, selectedEvent, onSelect,
}: VersionSelectorProps) {
  const { query, latestEvent, refresh } = history;
  const isCurrent = !historyId && !versionId;
  if (isCurrent && !query.data) {
    if (query.error) return <RequestFailure error={query.error} retry={() => void query.refetch()} />;
    return <p role="status">正在读取版本历史…</p>;
  }
  const events = new Map(query.data?.pages.flatMap(page => page.data.items.map(item => [item.historyId, item] as const)));
  if (selectedEvent) events.set(selectedEvent.historyId, selectedEvent);
  const staleMarker = query.error instanceof ApiError && query.error.code === "INVALID_MARKER";
  const currentEventId = latestEvent?.versionId === currentVersionId ? latestEvent?.historyId : undefined;
  const selected = historyId ? events.get(historyId) : undefined;
  const value = historyId ?? (isCurrent ? "current" : "");
  const label = selected ? historyTime.format(new Date(selected.observedAt))
    : historyId ? "采集记录" : versionId ? `源码版本 · ${versionId.slice(0, 12)}` : "当前版本";
  if (isCurrent && !events.size && !query.hasNextPage && !query.error) return <span className="version-selector">{label}</span>;
  return (
    <div className="version-selector">
      <Select.Root value={value} onValueChange={id => onSelect(id === "current" ? undefined : id)}>
        <Select.Trigger asChild aria-label={`选择版本或采集记录，${label}`}>
          <Button variant="ghost" size="sm" className="version-trigger">
            <History aria-hidden="true" /><span>{label}</span><UiIcon name="chevron" />
          </Button>
        </Select.Trigger>
        <Select.Portal><Select.Content className="list-select-menu" position="popper" align="start" sideOffset={4} collisionPadding={8}>
          <Select.Viewport>
            {!currentEventId && <Select.Item className="list-select-item" value="current">
              <Select.ItemText>当前版本</Select.ItemText><Select.ItemIndicator>✓</Select.ItemIndicator>
            </Select.Item>}
            {[...events.values()].map(event => {
              const isCurrentEntry = event.historyId === currentEventId;
              return <Select.Item key={event.historyId} className="list-select-item" value={isCurrentEntry ? "current" : event.historyId}>
                <Select.ItemText>
                  {isCurrentEntry && "当前版本 · "}{historyTime.format(new Date(event.observedAt))}{" "}
                  <small className="version-reason">{reasons[event.reason]} · {event.versionId.slice(0, 12)}{event.observedComplete === null ? " · 完整性未知" : !event.observedComplete && " · 当时不完整"}</small>
                </Select.ItemText>
                <Select.ItemIndicator>✓</Select.ItemIndicator>
              </Select.Item>;
            })}
          </Select.Viewport>
        </Select.Content></Select.Portal>
      </Select.Root>
      {query.hasNextPage && <small>已加载 {events.size} 条</small>}
      {staleMarker ? <RefreshNotice refresh={refresh} /> : query.error ? (
        <RequestFailure error={query.error} retry={() => void (query.isFetchNextPageError ? query.fetchNextPage() : query.refetch())} />
      ) : query.hasNextPage && <button type="button" disabled={query.isFetching} onClick={() => void query.fetchNextPage()}>
        {query.isFetchingNextPage ? "正在加载…" : "加载更多"}
      </button>}

    </div>
  );
}

function RefreshNotice({ refresh }: { refresh: () => void }) {
  return <p className="banner" role="alert">历史记录已更新。<button type="button" onClick={refresh}>刷新历史</button></p>;
}

export function HistoryFacts({ snapshot }: { snapshot: Snapshot }) {
  const { event, missingAssets } = snapshot;
  return <>
      <dl>
        {event.previousVersionId && <div><dt>切换前版本</dt><dd><code title={event.previousVersionId}>{event.previousVersionId.slice(0, 12)}</code></dd></div>}
        <div><dt>当轮缺件</dt><dd>{missingAssets === null ? "未记录" : missingAssets.length ? <ul>{missingAssets.map(asset =>
          <li key={asset.md5ext}><code>{asset.md5ext}</code> · {missingReasons[asset.reason] ?? asset.reason}</li>
        )}</ul> : "无缺件"}</dd></div>
      </dl>
  </>;
}
