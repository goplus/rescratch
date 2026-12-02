import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { UiIcon } from "../icons";
import { FilterPanel } from "./FilterPanel";
import { GallerySkeleton, ProjectResults } from "./ProjectResults";
import { listUrl, loadProjectPage, readListState, type ListState } from "./listModel";
import { DataSource, RequestFailure } from "./presentation";

export function ProjectList() {
  const [search, setSearch] = useState(window.location.search);
  const state = useMemo(() => readListState(search), [search]);
  const drawer = useRef<HTMLDialogElement>(null);

  useEffect(() => {
    const restore = () => setSearch(window.location.search);
    const mobile = window.matchMedia("(width < 768px)");
    const onResize = () => { if (!mobile.matches) drawer.current?.close(); };
    window.addEventListener("popstate", restore);
    mobile.addEventListener("change", onResize);
    return () => {
      window.removeEventListener("popstate", restore);
      mobile.removeEventListener("change", onResize);
    };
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
  const previous = useRef(new Map<string, string>());
  function pageKey(pageNumber: number) {
    return JSON.stringify([state.q, state.status, state.source, state.sort, pageNumber]);
  }

  const clear = () => change({ q: "", status: "", source: "", page: 1, marker: "" });
  function goToPage(target: number, marker = "") {
    previous.current.set(pageKey(number), state.marker);
    change({ page: target, marker });
    document.getElementById("main-content")?.focus({ preventScroll: true });
    window.scrollTo({ top: 0 });
  }
  const filters = { state, change, clear };
  const activeFilters = Number(Boolean(state.q)) + Number(Boolean(state.status)) + Number(Boolean(state.source));

  let results = <GallerySkeleton />;
  if (query.error) {
    results = <RequestFailure error={query.error} retry={() => void query.refetch()} />;
  } else if (page) {
    const pastLastItem = state.marker && page.items.length === 0;
    results = pastLastItem ? <div className="gallery-empty">
      <p>已到列表末尾</p><button type="button" onClick={() => goToPage(1)}>回到首页</button>
    </div> : <ProjectResults items={page.items} view={state.view} sort={state.sort} search={search} onClear={clear} />;
  }

  return <>
    <aside className="filter-sidebar" aria-label="作品筛选"><FilterPanel {...filters} /></aside>
    <dialog className="filter-drawer" ref={drawer} aria-label="作品筛选"
      onClick={event => {
        if (event.target !== event.currentTarget) return;
        const bounds = event.currentTarget.getBoundingClientRect();
        if (event.clientX >= bounds.right || event.clientY > bounds.bottom) event.currentTarget.close();
      }}>
      <div className="drawer-content"><FilterPanel {...filters} onClose={() => drawer.current?.close()} /></div>
    </dialog>
    <main className="list-content" id="main-content" tabIndex={-1}>
      <header className="gallery-header">
        <div>
          <div className="gallery-title"><h1>作品</h1><DataSource source={query.data?.source ?? null} /></div>
          <p className="result-count" role="status">{query.isError ? "查询失败" : page ? `本页 ${page.items.length} 部作品` : "正在查询作品…"}</p>
        </div>
        <div className="gallery-controls">
          <button type="button" className="drawer-trigger toolbar-control" aria-haspopup="dialog"
            onClick={() => drawer.current?.showModal()}><UiIcon name="filter" />筛选{activeFilters > 0 && ` (${activeFilters})`}</button>
          <label className="sort-control">
            <UiIcon name="sort" />
            <select aria-label="排序" value={state.sort} onChange={event => change({ sort: event.target.value === "observed" ? "observed" : "id" })}>
              <option value="id">作品 ID</option>
              <option value="observed">最近观察</option>
            </select>
            <UiIcon name="chevron" />
          </label>
          <div className="view-switch" role="group" aria-label="作品视图">
            {([["gallery", "grid", "画廊"], ["table", "table", "表格"]] as const).map(([value, icon, label]) =>
              <button type="button" key={value} aria-pressed={state.view === value} aria-label={label}
                onClick={() => change({ view: value })}><UiIcon name={icon} /><span>{label}</span></button>)}
          </div>
        </div>
      </header>
      <section className="results-section" aria-label="作品查询结果" aria-busy={!query.isError && !page}>
        {results}
      </section>
      {page && (number > 1 || state.marker || page.nextMarker) && <nav className="page-links" aria-label="作品列表分页">
        <button type="button" disabled={number <= 1 && !state.marker} onClick={() => goToPage(Math.max(1, number - 1), previous.current.get(pageKey(number - 1)))}>{number === 1 && state.marker ? "首页" : "上一页"}</button>
        <span>{state.marker && number === 1 ? "游标页" : `第 ${number} 页`}</span>
        <button type="button" disabled={!page.nextMarker} onClick={() => goToPage(number + 1, page.nextMarker)}>下一页</button>
      </nav>}
    </main>
  </>;
}
