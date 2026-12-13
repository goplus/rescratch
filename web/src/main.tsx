import { Breadcrumb, BreadcrumbItem, BreadcrumbLink, BreadcrumbList, BreadcrumbPage, BreadcrumbSeparator } from "./components/ui/breadcrumb";
import { Separator } from "./components/ui/separator";
import { Button } from "./components/ui/button";
import { useCallback, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { SidebarProvider, SidebarTrigger } from "./components/ui/sidebar";
import { Repositories } from "./Repositories";
import { PartnerAccess, type Auth } from "./PartnerAccess";
import { AppSidebar } from "./Navigation";
import { CollectionStatus } from "./collection/CollectionStatus";
import { StatusLink } from "./collection/reportPresentation";
import { ProjectDetail } from "./projects/ProjectDetail";
import { ProjectList } from "./projects/ProjectList";
import "./tokens.css";
import "./styles.css";
import "./detail.css";
import "./sidebar.css";

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
function App() {
  const [session, setSession] = useState<Auth>();
  useEffect(() => {
    const clear = () => setSession(undefined);
    const follow = (event: MouseEvent) => {
      if (event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
      const link = event.target instanceof Element ? event.target.closest("a[href]") : null;
      if (!(link instanceof HTMLAnchorElement) || link.target || link.hasAttribute("download") || link.origin !== window.location.origin) return;
      if (!/^\/(?:partners|repositories(?:\/[A-Za-z0-9_-]+)?|collection-status)?\/?$/.test(link.pathname) || link.hash) return;
      event.preventDefault();
      window.history.pushState(null, "", link.href);
      setLocation(currentLocation());
    };
    document.addEventListener("click", follow);
    window.addEventListener("pagehide", clear);
    return () => {
      document.removeEventListener("click", follow);
      window.removeEventListener("pagehide", clear);
    };
  }, []);
  const [location, setLocation] = useState(currentLocation);
  const { pathname: path, search, hash } = location;
  useEffect(() => {
    const onPop = () => setLocation(currentLocation());
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, []);
  const navigate = useCallback((to: string, replace = false) => {
    const href = to.includes("?") ? to : to + window.location.search;
    if (href === window.location.pathname + window.location.search + window.location.hash) return;
    if (replace) window.history.replaceState(window.history.state, "", href);
    else window.history.pushState(null, "", href);
    setLocation(currentLocation());
  }, []);
  const repos = /^\/repositories(?:\/([A-Za-z0-9_-]+))?\/?$/.exec(path);
  const repoTitle = repos ? repos[1] || "仓库" : "";
  const partners = /^\/partners\/?$/.test(path);
  const collectionRun = /^\/collection-status\/runs\/([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\/?$/.exec(path);
  const collectionStatus = /^\/collection-status\/?$/.test(path) || Boolean(collectionRun);
  const detail = /^\/projects\/(\d+)\/?$/.exec(path);
  const history = /^\/projects\/(\d+)\/history\/?$/.exec(path);
  const event = /^\/projects\/(\d+)\/history\/(\d+)(?:\/info)?\/?$/.exec(path);
  const version = /^\/projects\/(\d+)\/versions\/([0-9a-f]{8,64})(?:\/info)?\/?$/.exec(path);
  const parent = (history ?? event ?? version)?.[1];
  const params = new URLSearchParams(search);
  const archiveKind = params.get("archiveKind");
  const fromArchive = archiveKind === "first_archive" || archiveKind === "new_version";
  const archiveReturn = `/collection-status${search}#archive-events-heading`;
  if (fromArchive) {
    for (const name of ["archiveKind", "archivePage", "archiveMarker", "archiveTo"]) params.delete(name);
  }
  const listUrl = fromArchive ? (params.size ? `/?${params}` : "/") : "/" + search;
  const projectId = detail?.[1] ?? parent;
  useEffect(() => {
    if (path === "/collection-status" && hash === "#archive-events-heading") {
      document.getElementById("archive-events-heading")?.focus();
    }
  }, [path, search, hash]);
  useEffect(() => {
    document.title = repoTitle ? `${repoTitle} · Scratch Mirror` : partners ? "开发者中心 · Scratch Mirror" : collectionStatus ? "采集状态 · Scratch Mirror"
      : projectId ? `作品 #${projectId} · Scratch Mirror` : "Scratch Mirror";
  }, [repoTitle, partners, collectionStatus, projectId]);
  return (
    <SidebarProvider defaultOpen={!document.cookie.split("; ").includes("sidebar_state=false")}>
      <a className="skip-link" href="#main-content">跳到主要内容</a>
      <AppSidebar onRepos={Boolean(repos)} onPartners={partners} onList={path === "/"} onCollectionStatus={collectionStatus} />
      <div className={path === "/" ? "route-pane" : "route-pane detail-pane"}>
        {path === "/" ? <ProjectList /> : collectionStatus ? (
          <CollectionStatus runId={collectionRun?.[1]} search={search} navigate={navigate} />
        ) : (
          <>
            <header className="detail-nav-row">
              <SidebarTrigger />
              <Separator orientation="vertical" />
              {projectId && fromArchive && <Button asChild size="sm" variant="outline">
                <StatusLink href={archiveReturn} navigate={navigate}>返回最近收录</StatusLink>
              </Button>}
              <Breadcrumb aria-label="面包屑">
                <BreadcrumbList>
                  <BreadcrumbItem><BreadcrumbLink href={repos ? "/repositories" : listUrl}>{repos ? "仓库" : "作品列表"}</BreadcrumbLink></BreadcrumbItem>
                  <BreadcrumbSeparator />
                  {(event || version) && <>
                    <BreadcrumbItem><BreadcrumbLink href={`/projects/${projectId}${window.location.search}`}>作品详情</BreadcrumbLink></BreadcrumbItem>
                    <BreadcrumbSeparator />
                  </>}
                  <BreadcrumbItem><BreadcrumbPage>{repos ? repos[1] || (session ? "我的仓库" : "公开仓库") : partners ? "开发者中心" : event ? "采集记录" : version ? "源码版本" : projectId ? "作品详情" : "找不到这个页面"}</BreadcrumbPage></BreadcrumbItem>
                </BreadcrumbList>
              </Breadcrumb>
            </header>
            <main id="main-content" className="detail-content" tabIndex={-1}>
            {repos ? <Repositories key={path} repo={repos[1]} auth={session} /> : partners ? <PartnerAccess key={session?.appId} session={session} onSession={setSession} /> : projectId ? <ProjectDetail projectId={projectId} navigate={navigate} historyId={event?.[2]} versionId={version?.[2]} files={Boolean(parent) && !/\/info\/?$/.test(path)} /> : <h1>找不到这个页面</h1>}
            </main>
          </>
        )}
      </div>
    </SidebarProvider>
  );
}

function currentLocation() {
  const { pathname, search, hash } = window.location;
  return { pathname, search, hash };
}

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}><App /></QueryClientProvider>,
);
