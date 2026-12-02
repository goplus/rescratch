import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { IconNav } from "./Navigation";
import { ProjectDetail } from "./projects/ProjectDetail";
import { ProjectList } from "./projects/ProjectList";
import "./tokens.css";
import "./styles.css";
import "./detail.css";

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
const path = window.location.pathname;
const detail = /^\/projects\/(\d+)\/?$/.exec(path);
const listUrl = "/" + window.location.search;
if (detail) document.title = `作品 #${detail[1]} · Scratch Mirror`;

function App() {
  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">跳到主要内容</a>
      <IconNav onList={path === "/"} />
      {path === "/" ? <ProjectList /> : (
          <main id="main-content" className="detail-content" tabIndex={-1}>
            <a className="back-link" href={listUrl}>← 作品列表</a>
            {detail ? <ProjectDetail projectId={detail[1]} /> : <h1>找不到这个页面</h1>}
          </main>
      )}
    </div>
  );
}

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}><App /></QueryClientProvider>,
);
