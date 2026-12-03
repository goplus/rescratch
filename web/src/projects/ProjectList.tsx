import { SidebarTrigger } from "../components/ui/sidebar";
import { Pagination, PaginationContent, PaginationItem, PaginationLink, PaginationPrevious, PaginationNext, PaginationEllipsis } from "../components/ui/pagination";
import { Fragment, type MouseEvent, useEffect, useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { IconSearch, UiIcon } from "../icons";
import { ListSelect } from "./ListSelect";
import { GallerySkeleton, ProjectResults } from "./ProjectResults";
import { projectPageSize, listUrl, loadProjectPage, maxLegacyPage, MissingPageCursor, readListState, type ListState } from "./listModel";
import { DataSource, RequestFailure, statusLabels } from "./presentation";

export function ProjectList() {
  const [search, setSearch] = useState(window.location.search);
  const state = useMemo(() => readListState(search), [search]);

  useEffect(() => {
    const restore = () => setSearch(window.location.search);
    window.addEventListener("popstate", restore);
    return () => window.removeEventListener("popstate", restore);
  }, []);

  function change(changes: Partial<ListState>) {
    const url = listUrl(state, changes);
    if (url === window.location.pathname + window.location.search) return;
    window.history.pushState(null, "", url);
    setSearch(window.location.search);
  }

  const query = useQuery({
    queryKey: ["project-page", state.q, state.status, state.source, state.sort, state.marker, state.page],
    queryFn: ({ signal }) => loadProjectPage(state, signal),
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
  const page = query.data?.data;
  const number = query.data?.page ?? state.page;
  function cursorKey(pageNumber: number, marker: string) {
    return "rescratch:previous:" + JSON.stringify([projectPageSize, state.q, state.status, state.source, state.sort, pageNumber, marker]);
  }
  let previousMarker = query.data?.previousMarker;
  if (state.marker) {
    try {
      previousMarker = sessionStorage.getItem(cursorKey(number, state.marker)) ?? undefined;
    } catch { /* Page-number links still work when browser storage is unavailable. */ }
  }
  const goHome = (number === 1 && Boolean(state.marker)) || (previousMarker === undefined && number - 1 > maxLegacyPage);

  const clear = () => change({ q: "", status: "", source: "", page: 1, marker: "" });
  function goToPage(target: number, marker = "") {
    if (target === number + 1 && marker && query.data) {
      try {
        sessionStorage.setItem(cursorKey(target, marker), query.data.marker);
      } catch { /* Pagination remains available without session storage. */ }
    }
    change({ page: target, marker });
    document.getElementById("main-content")?.focus({ preventScroll: true });
    document.getElementById("project-results")?.scrollTo({ top: 0 });
    window.scrollTo({ top: 0 });
  }

  function pageLink(target: number, marker = "", disabled = false) {
    return {
      href: disabled ? undefined : listUrl(state, { page: target, marker }),
      "aria-disabled": disabled || undefined,
      onClick: (event: MouseEvent<HTMLAnchorElement>) => {
        if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
        event.preventDefault();
        if (!disabled && target !== number) goToPage(target, marker);
        else if (!disabled && goHome && state.marker && target === 1) goToPage(1);
      },
    };
  }

  const lastShortcut = Math.min(number + Number(Boolean(page?.nextMarker)), maxLegacyPage);
  const pageNumbers = Array.from({ length: lastShortcut }, (_, i) => i + 1)
    .filter(n => lastShortcut <= 5 || n === 1 || Math.abs(n - number) <= 1);
  if (!pageNumbers.includes(number)) pageNumbers.push(number);

  let results = <GallerySkeleton />;
  if (query.error instanceof MissingPageCursor) {
    results = <div className="gallery-empty"><p>{query.error.message}</p>
      <button type="button" onClick={() => goToPage(1)}>回到首页</button></div>;
  } else if (query.error) {
    results = <RequestFailure error={query.error} retry={() => void query.refetch()} />;
  } else if (page) {
    const pastLastItem = state.marker && page.items.length === 0;
    results = pastLastItem ? <div className="gallery-empty">
      <p>已到列表末尾</p><button type="button" onClick={() => goToPage(1)}>回到首页</button>
    </div> : <ProjectResults items={page.items} view={state.view} sort={state.sort} search={search} onClear={clear} />;
  }

  return <>
    <main className="list-content" id="main-content" tabIndex={-1}>
      <header className="gallery-header">
        <div>
          <div className="gallery-title"><SidebarTrigger /><h1>作品</h1><DataSource source={query.data?.source ?? null} /></div>
        </div>
        <div className="gallery-controls">
          <form className="filter-search" role="search" onSubmit={event => {
            event.preventDefault();
            const input = event.currentTarget.elements.namedItem("q") as HTMLInputElement;
            change({ q: input.value.trim() });
          }}>
            <IconSearch />
            <input key={state.q} type="search" name="q" defaultValue={state.q}
              placeholder="作品 ID 或标题" aria-label="作品 ID 或标题" />
          </form>
          <ListSelect label="上游状态" options={{ "": "全部", ...statusLabels }} value={state.status}
            onChange={status => change({ status })} />
          <ListSelect label="当前源码" options={{ "": "全部", complete: "完整", partial: "缺素材", unarchived: "尚未归档" }}
            value={state.source} onChange={source => change({ source })} />
          <ListSelect label="排序" options={{ id: "作品 ID", observed: "最近观察" }} value={state.sort}
            onChange={sort => change({ sort })} />
          <div className="view-switch" role="group" aria-label="作品视图">
            {([["gallery", "grid", "画廊"], ["table", "table", "表格"]] as const).map(([value, icon, label]) =>
              <button type="button" key={value} aria-pressed={state.view === value} aria-label={label} title={label}
                onClick={() => change({ view: value })}><UiIcon name={icon} /></button>)}
          </div>
        </div>
      </header>
      <section id="project-results" className="results-section" aria-label="作品查询结果" aria-busy={!query.isError && !page}>
        {results}
      </section>
      {page && <footer className="page-links">
        {Boolean(page.nextMarker || number > 1 || state.marker) && <Pagination aria-label="作品列表分页">
          <PaginationContent>
            <PaginationItem><PaginationPrevious aria-label={goHome ? "返回首页" : "上一页"}
              {...pageLink(goHome ? 1 : Math.max(1, number - 1), goHome || !state.marker ? "" : previousMarker, number <= 1 && !state.marker)} /></PaginationItem>
            {pageNumbers.map((n, i) => <Fragment key={n}>
              {i > 0 && n > pageNumbers[i - 1] + 1 && <PaginationItem><PaginationEllipsis /></PaginationItem>}
              <PaginationItem><PaginationLink aria-label={`第 ${n} 页`} isActive={n === number}
                {...pageLink(n, n === number ? state.marker : n === number + 1 ? page.nextMarker : "")}>{n}</PaginationLink></PaginationItem>
            </Fragment>)}
            <PaginationItem><PaginationNext aria-label="下一页" {...pageLink(number + 1, page.nextMarker, !page.nextMarker)} /></PaginationItem>
          </PaginationContent>
        </Pagination>}
      </footer>}
    </main>
  </>;
}
