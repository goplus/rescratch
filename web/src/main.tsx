import { Breadcrumb, BreadcrumbItem, BreadcrumbLink, BreadcrumbList, BreadcrumbPage, BreadcrumbSeparator } from "./components/ui/breadcrumb";
import { Separator } from "./components/ui/separator";
import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { SidebarProvider, SidebarTrigger } from "./components/ui/sidebar";
import { AppSidebar } from "./Navigation";
import { ProjectDetail } from "./projects/ProjectDetail";
import { ProjectList } from "./projects/ProjectList";
import "./tokens.css";
import "./styles.css";
import "./detail.css";
import "./sidebar.css";

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
function App() {
  const [path, setPath] = useState(window.location.pathname);
  useEffect(() => {
    const onPop = () => setPath(window.location.pathname);
    window.addEventListener("popstate", onPop);
    return () => window.removeEventListener("popstate", onPop);
  }, []);
  function navigate(to: string) {
    if (to === path) return;
    window.history.pushState(null, "", to + window.location.search);
    setPath(to);
  }
  const detail = /^\/projects\/(\d+)\/?$/.exec(path);
  const history = /^\/projects\/(\d+)\/history\/?$/.exec(path);
  const event = /^\/projects\/(\d+)\/history\/(\d+)(?:\/info)?\/?$/.exec(path);
  const version = /^\/projects\/(\d+)\/versions\/([0-9a-f]{8,64})(?:\/info)?\/?$/.exec(path);
  const parent = (history ?? event ?? version)?.[1];
  const listUrl = "/" + window.location.search;
  const projectId = detail?.[1] ?? parent;
  useEffect(() => {
    if (projectId) document.title = `作品 #${projectId} · Scratch Mirror`;
  }, [projectId]);
  return (
    <SidebarProvider defaultOpen={!document.cookie.split("; ").includes("sidebar_state=false")}>
      <a className="skip-link" href="#main-content">跳到主要内容</a>
      <AppSidebar onList={path === "/"} />
      <div className={path === "/" ? "route-pane" : "route-pane detail-pane"}>
        {path === "/" ? <ProjectList /> : (
          <>
            <header className="detail-nav-row">
              <SidebarTrigger />
              <Separator orientation="vertical" />
              <Breadcrumb aria-label="面包屑">
                <BreadcrumbList>
                  <BreadcrumbItem><BreadcrumbLink href={listUrl}>作品列表</BreadcrumbLink></BreadcrumbItem>
                  <BreadcrumbSeparator />
                  {(event || version) && <>
                    <BreadcrumbItem><BreadcrumbLink href={`/projects/${projectId}${window.location.search}`}>作品详情</BreadcrumbLink></BreadcrumbItem>
                    <BreadcrumbSeparator />
                  </>}
                  <BreadcrumbItem><BreadcrumbPage>{event ? "采集记录" : version ? "源码版本" : projectId ? "作品详情" : "找不到这个页面"}</BreadcrumbPage></BreadcrumbItem>
                </BreadcrumbList>
              </Breadcrumb>
            </header>
            <main id="main-content" className="detail-content" tabIndex={-1}>
            {projectId ? <ProjectDetail projectId={projectId} navigate={navigate} historyId={event?.[2]} versionId={version?.[2]} files={Boolean(parent) && !/\/info\/?$/.test(path)} /> : <h1>找不到这个页面</h1>}
            </main>
          </>
        )}
      </div>
    </SidebarProvider>
  );
}

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}><App /></QueryClientProvider>,
);
