import { useState } from "react";
import { useInfiniteQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { ApiError } from "../projects/api";
import { collectionApi, type ArchiveKind } from "./api";
import { StatusError, StatusLink, Time } from "./reportPresentation";

const kinds: ArchiveKind[] = ["first_archive", "new_version"];
const labels = { first_archive: "首次收录", new_version: "新版本" };
const statuses = { complete: "完整", partial: "部分缺件", failed: "采集失败" };

export function ArchiveEvents({ navigate }: { navigate: (href: string) => void }) {
  const [kind, setKind] = useState<ArchiveKind>("first_archive");
  const client = useQueryClient();
  const queryKey = ["archive-events", kind];
  const events = useInfiniteQuery({
    queryKey,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ pageParam, signal }) => collectionApi.archiveEvents(kind, pageParam, signal),
    getNextPageParam: last => last.nextMarker,
  });
  const items = events.data?.pages.flatMap(page => page.items) ?? [];
  const reset = (selected: ArchiveKind) => void client.resetQueries({ queryKey: ["archive-events", selected], exact: true });

  return <section aria-labelledby="archive-events-heading">
    <div className="collection-heading">
      <h2 id="archive-events-heading">最近收录</h2>
      <Button variant="outline" size="sm" disabled={events.isFetching} onClick={() => reset(kind)}>刷新收录</Button>
    </div>
    <div className="collection-archive-filters" role="group" aria-label="归档类型">
      {kinds.map(value => (
        <Button key={value} size="sm" variant={kind === value ? "default" : "outline"}
          aria-pressed={kind === value} onClick={() => {
            if (kind === value) return;
            reset(value);
            setKind(value);
          }}>{labels[value]}</Button>
      ))}
    </div>
    {events.isPending && <p role="status">正在读取最近收录…</p>}
    {(!events.error || events.isFetchNextPageError) && (items.length > 0 ? (
      <Table aria-label={labels[kind]}>
        <TableHeader><TableRow>
          <TableHead scope="col">作品 ID</TableHead>
          <TableHead scope="col">版本</TableHead>
          <TableHead scope="col">归档时间</TableHead>
          <TableHead scope="col">归档时的采集状态</TableHead>
        </TableRow></TableHeader>
        <TableBody>{items.map(item => (
          <TableRow key={item.projectId + "/" + item.versionId}>
            <TableCell><code>{item.projectId}</code></TableCell>
            <TableCell>
              <StatusLink href={"/projects/" + item.projectId + "/versions/" + item.versionId} navigate={navigate}>
                <code title={item.versionId}>{item.versionId.slice(0, 12)}</code>
              </StatusLink>
            </TableCell>
            <TableCell><Time value={item.publishedAt} /></TableCell>
            <TableCell>{statuses[item.collectionStatus]}</TableCell>
          </TableRow>
        ))}</TableBody>
      </Table>
    ) : events.isSuccess && <p className="empty-note">暂无{labels[kind]}</p>)}
    {events.error ? <StatusError error={events.error} retry={
      events.error instanceof ApiError && events.error.code === "INVALID_MARKER" ? () => reset(kind)
        : () => void (events.isFetchNextPageError ? events.fetchNextPage() : events.refetch())
    } /> : events.hasNextPage && (
      <Button variant="outline" size="sm" className="collection-more" disabled={events.isFetching}
        onClick={() => void events.fetchNextPage()}>{events.isFetchingNextPage ? "正在加载…" : "加载更多"}</Button>
    )}
  </section>;
}
