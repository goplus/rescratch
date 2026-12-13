import type { Auth } from "./PartnerAccess";
import { downloadBlob } from "./projects/saveVersionZip";
import { useState } from "react";
import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { BookOpen, ChevronRight, Download, FileText, GitCommitHorizontal, History, RefreshCw, Search } from "lucide-react";
import { Button } from "./components/ui/button";
import { Input } from "./components/ui/input";
import "./repositories.css";

type Repo = { repoId: string; head: string; message: string; fileCount: number };
type Commit = { commitId: string; parent: string; message: string };
type Entry = { path: string; size: number; sha256: string };
type Source = { root: string; auth?: Auth };
function fetchRepo(url: string, auth?: Auth, signal?: AbortSignal) {
  return fetch(url, { signal, redirect: "error", credentials: "omit", cache: "no-store",
    headers: auth ? { Authorization: `Bearer ${auth.recoveryKey}` } : undefined });
}

async function read<T>(url: string, signal: AbortSignal, auth?: Auth): Promise<T> {
  const response = await fetchRepo(url, auth, signal);
  if (!response.ok) throw new Error("无法读取仓库");
  return response.json();
}

export function Repositories({ repo, auth }: { repo?: string; auth?: Auth }) {
  const root = auth ? `/internal/v1/partner/apps/${encodeURIComponent(auth.appId)}/repos` : "/internal/v1/partner/public/repos";
  return <div className="repos">
    {repo ? <Repository repo={repo} root={root} auth={auth} /> : <Catalog root={root} auth={auth} />}
  </div>;
}

function Catalog({ root, auth }: Source) {
  const [q, search] = useState("");
  const list = useInfiniteQuery({
    queryKey: [root, q], gcTime: 0, initialPageParam: "",
    queryFn: ({ pageParam, signal }) => read<{items: Repo[]; next: string}>(`${root}?${new URLSearchParams({q, after: pageParam})}`, signal, auth),
    getNextPageParam: page => page.next || undefined,
  });
  const items = list.data?.pages.flatMap(p => p.items) ?? [];
  return <>
    <div className="repo-row"><h1>{auth ? "我的仓库" : "公开仓库"}</h1><Button variant="outline" disabled={list.isFetching} onClick={() => list.refetch()}><RefreshCw />刷新</Button></div>
    <p>{auth ? "当前应用创建或导入的仓库，包括未公开的历史仓库。" : "浏览公开仓库的文件和历史版本。"}</p>
    <form className="repo-row repo-search" onSubmit={e => { e.preventDefault(); search(String(new FormData(e.currentTarget).get("name")).trim()); }}>
      <Input name="name" aria-label="搜索仓库" placeholder="按仓库名搜索" maxLength={128} onChange={e => { if (!e.target.value) search(""); }} />
      <Button><Search />搜索</Button>
    </form>
    {list.isError ? <p role="alert">无法加载仓库，请检查服务后刷新。</p> : list.isPending ? <p>正在加载仓库…</p> : !items.length ? <p>{q ? "没有匹配的仓库。" : auth ? "当前应用尚未创建仓库。" : "暂无公开仓库。"}</p> : null}
    <div className="repo-list">{items.map(item => <a key={item.repoId} className="repo-row" href={`/repositories/${item.repoId}`}>
      <BookOpen size={20} /><div><strong>{item.repoId}</strong><p>{item.head ? item.message || "未填写提交说明" : "还没有提交"}</p></div>
      {item.head && <small>{item.fileCount} 个文件 · <code>{item.head.slice(0, 8)}</code></small>}<ChevronRight size={17} />
    </a>)}</div>
    {list.hasNextPage && <Button variant="outline" disabled={list.isFetching} onClick={() => list.fetchNextPage()}>加载更多仓库</Button>}
  </>;
}

function Repository({ repo, root, auth }: Source & { repo: string }) {
  const [selected, select] = useState("");
  const history = useInfiniteQuery({
    queryKey: [root, "history", repo], gcTime: 0, initialPageParam: "",
    queryFn: ({ pageParam, signal }) => read<{head: string; items: Commit[]}>(`${root}/${repo}/history?start=${pageParam}`, signal, auth),
    getNextPageParam: page => page.items.at(-1)?.parent || undefined,
  });
  const head = history.data?.pages[0].head;
  const commits = history.data?.pages.flatMap(p => p.items) ?? [];
  const current = commits.find(c => c.commitId === selected) ?? commits[0];
  return <>
    <div className="repo-row"><h1>{repo}</h1><Button variant="outline" disabled={history.isFetching} onClick={() => { select(""); void history.refetch(); }}><RefreshCw />刷新主线</Button></div>
    {history.isError && <p role="alert">仓库不可用或加载失败，请刷新重试。</p>}
    {history.isPending ? <p>正在加载记录…</p> : !current && !history.isError ? <p>仓库已创建。首次执行 rescratch push 后，点击「刷新主线」查看文件。</p> : null}
    {current && <div className="repo-grid">
      <aside><h2><History size={17} />提交历史</h2>
        {commits.map(c => <button type="button" key={c.commitId} aria-pressed={current === c} onClick={() => select(c.commitId)}>
          <strong>{c.message || "未填写提交说明"}</strong><small><GitCommitHorizontal size={15} />{c.commitId.slice(0, 8)} {c.commitId === head && "· 最新"}</small>
        </button>)}
        {history.hasNextPage && <Button variant="ghost" disabled={history.isFetching} onClick={() => history.fetchNextPage()}>加载更早提交</Button>}
      </aside>
      <Snapshot root={root} auth={auth} key={current.commitId} repo={repo} commit={current} />
    </div>}
  </>;
}

async function verified(url: string, file: Entry, auth?: Auth, signal?: AbortSignal) {
  const response = await fetchRepo(url, auth, signal);
  if (!response.ok) throw new Error("文件读取失败");
  const data = await response.arrayBuffer();
  const digest = await crypto.subtle.digest("SHA-256", data);
  const hash = Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2, "0")).join("");
  if (data.byteLength !== file.size || hash !== file.sha256) throw new Error("文件校验失败");
  return new Uint8Array(data);
}

function Snapshot({ repo, commit, root, auth }: Source & { repo: string; commit: Commit }) {
  const base = `${root}/${repo}/commits/${commit.commitId}`;
  const files = useQuery({queryKey: [base], gcTime: 0, queryFn: ({signal}) => read<{files: Entry[]}>(`${base}/files`, signal, auth)});
  const entries = files.data?.files ?? [];
  const [path, select] = useState("");
  const file = entries.find(f => f.path === path) ?? entries[0];
  const [progress, setProgress] = useState<number | null>(null);
  const busy = progress !== null;
  const [error, setError] = useState(false);
  const url = (f: Entry) => `${base}/file?path=${encodeURIComponent(f.path)}`;
  const preview = useQuery({queryKey: [base, file?.path], gcTime: 0, enabled: !!file && file.size <= 256 * 1024, queryFn: async ({signal}) => {
    const bytes = await verified(url(file), file, auth, signal);
    if (bytes.includes(0)) return null;
    try { return new TextDecoder("utf-8", {fatal: true}).decode(bytes); } catch { return null; }
  }});
  async function download() {
    setProgress(0); setError(false);
    try {
      const { ZipWriter, BlobWriter, Uint8ArrayReader } = await import("@zip.js/zip.js/lib/zip-core-native.js");
      const zip = new ZipWriter(new BlobWriter("application/zip"), {useWebWorkers: false, level: 0});
      for (let i = 0; i < entries.length; i += 4) {
        const batch = entries.slice(i, i + 4);
        const contents = await Promise.all(batch.map(async f => {
          if (f.path.split("/").some(part => !part || part === "." || part === ".." || /[\\:]/.test(part))) throw new Error("路径不安全");
          return verified(url(f), f, auth);
        }));
        for (const [index, f] of batch.entries()) {
          await zip.add(f.path, new Uint8ArrayReader(contents[index]));
          setProgress(i + index + 1);
        }
      }
      downloadBlob(await zip.close(), `${repo}-${commit.commitId.slice(0,8)}.zip`);
    } catch { setError(true); } finally { setProgress(null); }
  }
  return <section>
    <div className="repo-row"><h2>{commit.message || "未填写提交说明"}</h2><Button disabled={!files.data || busy} onClick={download}><Download />{busy ? `正在打包 ${progress} / ${entries.length}` : "下载此版本"}</Button></div>
    <p><code>{commit.commitId}</code></p>
    {error && <p role="alert">下载或校验失败，请重试。</p>}
    {files.isError ? <p role="alert">文件列表读取失败。</p> : files.isPending ? <p>正在读取文件…</p> : <p>{entries.length} 个文件</p>}
    <div className="repo-list">{entries.map(f => <button key={f.path} className="repo-row" aria-pressed={file === f} onClick={() => select(f.path)}><FileText size={16} />{f.path}<small>{f.size.toLocaleString()} B</small></button>)}</div>
    {file && <article>
      <div className="repo-row"><strong>{file.path}</strong><Button variant="outline" onClick={async () => {
        setError(false);
        try { const bytes = await verified(url(file), file, auth); downloadBlob(new Blob([bytes]), file.path.split("/").pop() || file.path); }
        catch { setError(true); }
      }}>下载文件</Button></div>
      {file.size > 256 * 1024 ? <p>超过 256 KiB，请下载后查看。</p> : preview.isError ? <p role="alert">无法读取文件或 SHA-256 校验未通过。</p> : preview.isPending ? <p>正在校验…</p> : <>
        {preview.data === null ? <p>二进制文件，请下载后查看。</p> : <pre>{preview.data}</pre>}
        <small className="repo-ok">SHA-256 校验通过</small>
      </>}
      <p><code>{file.sha256}</code></p>
    </article>}
  </section>;
}
