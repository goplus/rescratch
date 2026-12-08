import { type MouseEvent } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { Pagination, PaginationContent, PaginationItem, PaginationLink, PaginationNext, PaginationPrevious } from "../components/ui/pagination";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { ApiError } from "../projects/api";
import { collectionApi, type ArchiveKind } from "./api";
import { StatusError, StatusLink, Time } from "./reportPresentation";

const kinds: ArchiveKind[] = ["first_archive", "new_version"];
const labels = { first_archive: "首次收录", new_version: "新版本" };
const statuses = { complete: "完整", partial: "部分缺件", failed: "采集失败" };

export function ArchiveEvents({ search, navigate }: { search: string; navigate: (href: string) => void }) {
  const params = new URLSearchParams(search);
  const kind = params.get("archiveKind") === "new_version" ? "new_version" : "first_archive";
  const page = Number(params.get("archivePage"));
  const marker = Number.isSafeInteger(page) && page > 1 ? params.get("archiveMarker") || undefined : undefined;
  const currentPage = marker ? page : 1;
  const client = useQueryClient();
  const events = useQuery({
    queryKey: ["archive-events", kind, marker],
    queryFn: ({ signal }) => collectionApi.archiveEvents(kind, marker, signal),
    staleTime: 60_000,
  });
  const items = events.data?.items ?? [];
  const nextMarker = events.data?.nextMarker;
  const cursorKey = (cursor: string) => "rescratch:archive-previous:" + JSON.stringify([kind, cursor]);
  let previousMarker: string | undefined;
  if (marker && currentPage > 2) {
    try { previousMarker = sessionStorage.getItem(cursorKey(marker)) ?? undefined; }
    catch { /* The first page remains available without session storage. */ }
  }
  const previousPage = previousMarker ? currentPage - 1 : 1;

  function archiveSearch(selected: ArchiveKind, targetPage: number, cursor?: string) {
    const next = new URLSearchParams(search);
    next.set("archiveKind", selected);
    next.delete("archivePage");
    next.delete("archiveMarker");
    if (cursor) {
      next.set("archivePage", String(targetPage));
      next.set("archiveMarker", cursor);
    }
    return "?" + next.toString();
  }

  function statusUrl(selected: ArchiveKind, targetPage: number, cursor?: string) {
    return "/collection-status" + archiveSearch(selected, targetPage, cursor) + "#archive-events-heading";
  }

  function pageLink(targetPage: number, cursor?: string, disabled = false) {
    if (disabled) return { "aria-disabled": true as const };
    const href = statusUrl(kind, targetPage, cursor);
    return {
      href,
      onClick: (event: MouseEvent<HTMLAnchorElement>) => {
        if (cursor && targetPage > currentPage) {
          try { sessionStorage.setItem(cursorKey(cursor), marker ?? ""); }
          catch { /* Forward links carry their own cursor. */ }
        }
        if (event.button || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
        event.preventDefault();
        navigate(href);
      },
    };
  }

  function refresh() {
    if (!marker) {
      void events.refetch();
      return;
    }
    void client.invalidateQueries({ queryKey: ["archive-events", kind, undefined], exact: true, refetchType: "none" });
    navigate(statusUrl(kind, 1));
  }

  return <section aria-labelledby="archive-events-heading">
    <div className="collection-heading">
      <h2 id="archive-events-heading" tabIndex={-1}>最近收录</h2>
      <Button variant="outline" size="sm" disabled={events.isFetching} onClick={refresh}>刷新收录</Button>
    </div>
    <div className="collection-archive-filters" role="group" aria-label="归档类型">
      {kinds.map(value => (
        <Button key={value} size="sm" variant={kind === value ? "default" : "outline"}
          aria-pressed={kind === value} onClick={() => {
            if (kind === value) return;
            navigate(statusUrl(value, 1));
          }}>{labels[value]}</Button>
      ))}
    </div>
    {events.isPending && <p role="status">正在读取最近收录…</p>}
    {items.length > 0 ? (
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
              <StatusLink href={"/projects/" + item.projectId + "/versions/" + item.versionId + archiveSearch(kind, currentPage, marker)} navigate={navigate}>
                <code title={item.versionId}>{item.versionId.slice(0, 12)}</code>
              </StatusLink>
            </TableCell>
            <TableCell><Time value={item.publishedAt} /></TableCell>
            <TableCell>{statuses[item.collectionStatus]}</TableCell>
          </TableRow>
        ))}</TableBody>
      </Table>
    ) : events.isSuccess && <p className="empty-note">{marker ? "此页暂无记录" : `暂无${labels[kind]}`}</p>}
    {events.error && <StatusError error={events.error} retry={
      marker && events.error instanceof ApiError && events.error.code === "INVALID_MARKER"
        ? refresh : () => void events.refetch()
    } />}
    {(items.length > 0 || currentPage > 1) && <footer className="page-links">
      <Pagination aria-label="最近收录分页">
        <PaginationContent>
          <PaginationItem><PaginationPrevious aria-label={previousPage < currentPage - 1 ? "返回第 1 页" : "上一页"}
            {...pageLink(previousPage, previousMarker, currentPage === 1)} /></PaginationItem>
          {currentPage > 1 && <PaginationItem><PaginationLink aria-label={`第 ${previousPage} 页`}
            {...pageLink(previousPage, previousMarker)}>{previousPage}</PaginationLink></PaginationItem>}
          <PaginationItem><PaginationLink aria-label={`第 ${currentPage} 页`} isActive>{currentPage}</PaginationLink></PaginationItem>
          {nextMarker && <PaginationItem><PaginationLink aria-label={`第 ${currentPage + 1} 页`}
            {...pageLink(currentPage + 1, nextMarker)}>{currentPage + 1}</PaginationLink></PaginationItem>}
          <PaginationItem><PaginationNext aria-label="下一页" {...pageLink(currentPage + 1, nextMarker, !nextMarker)} /></PaginationItem>
        </PaginationContent>
      </Pagination>
    </footer>}
  </section>;
}
