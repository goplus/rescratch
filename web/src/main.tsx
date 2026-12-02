import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ProjectDetail } from "./projects/ProjectDetail";
import { ProjectList } from "./projects/ProjectList";
import "./styles.css";

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
const path = window.location.pathname;
const detail = /^\/projects\/(\d+)\/?$/.exec(path);
const listUrl = "/" + window.location.search;
if (detail) document.title = `作品 #${detail[1]} · rescratch`;

function App() {
  return (
    <>
      <header className="masthead">
        <div className="frame brand-row">
          <a className="brand" href="/">rescratch</a>
          <span>Scratch 作品归档</span>
        </div>
      </header>
      <main className="frame">
        {path === "/" ? <ProjectList /> : (
          <>
            <a className="back" href={listUrl}>← 返回作品目录</a>
            {detail ? <ProjectDetail projectId={detail[1]} /> : <h1>找不到这个页面</h1>}
          </>
        )}
      </main>
    </>
  );
}

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}><App /></QueryClientProvider>,
);
