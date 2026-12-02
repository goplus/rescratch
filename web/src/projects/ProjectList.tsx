import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { UiIcon } from "../icons";
import { FilterPanel } from "./FilterPanel";
import { GallerySkeleton, ProjectResults } from "./ProjectResults";
import { listUrl, loadMarkerAnchor, loadProjectCatalog, readListState, selectProjectPage, type ListState } from "./listModel";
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

  const catalog = useQuery({
    queryKey: ["project-catalog", state.q],
    queryFn: ({ signal }) => loadProjectCatalog(state.q, signal),
    staleTime: 60_000,
  });
  const anchor = useQuery({
    queryKey: ["project-marker", state.q, state.status, state.marker],
    queryFn: ({ signal }) => loadMarkerAnchor(state, signal),
    enabled: Boolean(state.marker),
  });
  const page = useMemo(() => {
    if (!catalog.data || (state.marker && !anchor.isSuccess)) return undefined;
    return selectProjectPage(catalog.data.items, state, anchor.data);
  }, [catalog.data, state, anchor.data, anchor.isSuccess]);
  const failure = catalog.isError ? catalog : state.marker && anchor.isError ? anchor : undefined;

  const clear = () => change({ q: "", status: "", source: "", page: 1, marker: "" });
  function goToPage(number: number) {
    change({ page: number, marker: "" });
    document.getElementById("main-content")?.focus({ preventScroll: true });
    window.scrollTo({ top: 0 });
  }
  const filters = { state, statusCounts: page?.statusCounts, sourceCounts: page?.sourceCounts, change, clear };
  const activeFilters = Number(Boolean(state.q)) + Number(Boolean(state.status)) + Number(Boolean(state.source));

  let results = <GallerySkeleton />;
  if (failure?.error) {
    results = <RequestFailure error={failure.error} retry={() => void failure.refetch()} />;
  } else if (page) {
    const pastLastItem = state.marker && page.total > 0 && page.items.length === 0;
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
          <div className="gallery-title"><h1>作品</h1><DataSource source={catalog.data?.source ?? null} /></div>
          <p className="result-count" role="status">{failure ? "查询失败" : page ? `共 ${page.total} 部作品` : "正在查询作品…"}</p>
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
      <section className="results-section" aria-label="作品查询结果" aria-busy={!failure && !page}>
        {results}
      </section>
      {page && page.pageCount > 1 && <nav className="page-links" aria-label="作品列表分页">
        <button type="button" disabled={page.page <= 1} onClick={() => goToPage(page.page - 1)}>上一页</button>
        <span>第 {page.page} / {page.pageCount} 页</span>
        <button type="button" disabled={page.page >= page.pageCount} onClick={() => goToPage(page.page + 1)}>下一页</button>
      </nav>}
    </main>
  </>;
}
