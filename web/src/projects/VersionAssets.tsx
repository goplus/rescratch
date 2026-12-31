import { Download, Eye, Play, Search } from "lucide-react";
import { Badge } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle, DialogTrigger } from "../components/ui/dialog";
import { InputGroup, InputGroupAddon, InputGroupInput } from "../components/ui/input-group";
import { Pagination, PaginationContent, PaginationEllipsis, PaginationItem, PaginationLink, PaginationNext, PaginationPrevious } from "../components/ui/pagination";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { ListSelect } from "./ListSelect";
import { Fragment, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { ApiError, getProject, getVersionAssets, versionHistoryQuery } from "./api";
import { ArchiveImage } from "./ArchiveImage";
import { contentUrl } from "./contentUrl";
import { ExportVersion } from "./ExportVersion";
import { formatLabels } from "./projectDisplay";
import { RequestFailure } from "./presentation";

const statusLabels = { ok: "已归档", on_demand: "按需读取", missing: "缺失", bad_hash: "校验失败", lost: "已丢失" };

function MirrorImage({ path, name }: { path: string; name: string }) {
  if (!contentUrl(path)) return null;
  return <Dialog>
    <DialogTrigger asChild><Button variant="ghost" size="icon-sm" aria-label={`预览 ${name}`}><Eye /></Button></DialogTrigger>
    <DialogContent>
      <DialogHeader><DialogTitle>图片预览</DialogTitle><DialogDescription>{name}</DialogDescription></DialogHeader>
      <ArchiveImage className="max-h-[60vh] max-w-full" path={path} fallback={<p role="status">图片不可用。</p>} />
    </DialogContent>
  </Dialog>;
}

function AssetAudio({ src, name }: { src: string; name: string }) {
  const [failed, setFailed] = useState(false);
  return <Dialog onOpenChange={() => setFailed(false)}>
    <DialogTrigger asChild><Button variant="ghost" size="icon-sm" aria-label={`试听 ${name}`}><Play /></Button></DialogTrigger>
    <DialogContent>
      <DialogHeader><DialogTitle>音频试听</DialogTitle><DialogDescription>{name}</DialogDescription></DialogHeader>
      {failed ? <p role="status">无法在浏览器中试听，可下载原文件。</p> :
        <audio controls autoPlay crossOrigin="anonymous" src={src} aria-label={`播放 ${name}`} onError={() => setFailed(true)} />}
    </DialogContent>
  </Dialog>;
}

export function VersionAssets({ projectId, versionId, historyId, missing }: { projectId: string; versionId: string; historyId?: string; missing?: { md5ext: string }[] }) {
  const query = useQuery({
    queryKey: ["project-version-assets", projectId, versionId, historyId],
    queryFn: ({ signal }) => getVersionAssets(projectId, versionId, signal, historyId),
  });
  const project = useQuery({ queryKey:["project",projectId], queryFn:({signal}) => getProject(projectId,signal), enabled: missing === undefined });
  const [search,setSearch] = useState("");
  const [type,setType] = useState("");
  const [status,setStatus] = useState("");
  const [page,setPage] = useState(0);
  if (query.isPending) return <><p role="status">正在读取素材清单…</p></>;
  if (query.error instanceof ApiError && query.error.code === "VERSION_NOT_FOUND") return <><p>该作品没有此源码版本。</p></>;
  if (query.isError) return <><RequestFailure error={query.error} retry={() => void query.refetch()} /></>;
  const { assets, version } = query.data.data;
  const frozenMissing = new Set(missing?.map(item => item.md5ext));
  const filtered = assets.filter(asset => asset.md5ext.includes(search.trim().toLowerCase()) && (!type || (asset.contentType ?? "未记录") === type) && (!status || asset.status === status));
  const pages = Math.max(1,Math.ceil(filtered.length / 25));
  const currentPage = Math.min(page,pages - 1);
  const visible = filtered.slice(currentPage*25,(currentPage+1)*25);
  const types = [...new Set(assets.map(asset => asset.contentType ?? "未记录"))].sort();
  const shortcuts = [...new Set([0, currentPage - 1, currentPage, currentPage + 1, pages - 1])]
    .filter(number => number >= 0 && number < pages).sort((a, b) => a - b);
  function pageLink(number: number) {
    if (number < 0 || number >= pages) return { "aria-disabled": true as const };
    return { href: "#version-files", onClick: (event: React.MouseEvent) => {
      event.preventDefault();
      setPage(number);
      document.getElementById("version-files")?.scrollIntoView({ block: "start" });
    }};
  }
  return <section className="file-section" id="version-files">
    <div className="version-toolbar file-tools">
      {assets.length > 0 && <>
      <InputGroup><InputGroupInput aria-label="搜索文件名" placeholder="搜索文件名" value={search} onChange={e => {setSearch(e.target.value); setPage(0);}} />
        <InputGroupAddon><Search /></InputGroupAddon></InputGroup>
      <ListSelect label="全部类型" options={{ "": "全部类型", ...Object.fromEntries(types.map(t => [t,t])) }} value={type} onChange={value => {setType(value); setPage(0);}} />
      <ListSelect label="全部状态" options={{ "": "全部状态", ...statusLabels }} value={status} onChange={value => {setStatus(value); setPage(0);}} />
    </>}
      <div className="file-actions">
      <Button asChild variant="outline" size="sm"><a href={`/api/v1/projects/${projectId}/versions/${version.versionId}/raw${versionHistoryQuery(historyId)}`} aria-label="下载原始源码" download><Download />下载源码</a></Button>
      <ExportVersion key={`${projectId}/${version.versionId}`} projectId={projectId} version={version} historyId={historyId} current={missing === undefined && version.versionId === project.data?.data.currentVersion?.versionId} />
      </div>
    </div>
    <p>{formatLabels[version.format] ?? version.format} · 源码 {version.byteSize} 字节 · 引用素材 {version.assetCount} 个</p>
    {project.isError && !missing && <RequestFailure error={project.error} retry={() => void project.refetch()} />}
    {assets.length === 0 ? <p>该版本未引用外部素材。</p> :
    !visible.length ? <p>没有符合条件的文件。</p> : <Table className="version-assets" aria-label="版本素材清单">
      <TableHeader><TableRow><TableHead scope="col">文件名</TableHead><TableHead scope="col">类型</TableHead><TableHead scope="col">大小</TableHead><TableHead scope="col">现在归档状态</TableHead>{missing && <TableHead scope="col">当时</TableHead>}</TableRow></TableHeader>
      <TableBody>{visible.map(asset => {
        const path = (asset.status === "ok" || asset.status === "on_demand") && asset.downloadPath ===
          `/api/v1/projects/${projectId}/versions/${version.versionId}/assets/${asset.md5ext}${versionHistoryQuery(historyId)}` ? asset.downloadPath : undefined;
        const audio = asset.contentType?.startsWith("audio/") ? contentUrl(path) : undefined;
        return (
        <TableRow key={asset.md5ext}>
          <TableCell><div className="asset-file">{asset.contentType?.startsWith("image/") && (asset.status === "on_demand" && path
            ? <MirrorImage path={path} name={asset.md5ext} />
            : <ArchiveImage className="asset-thumb" path={path} />)}
            {path ? <a href={path} download={asset.md5ext} aria-label={`下载素材 ${asset.md5ext}`}><code>{asset.md5ext}</code></a>
              : <code>{asset.md5ext}</code>}
            {audio && <AssetAudio key={audio} src={audio} name={asset.md5ext} />}</div>
          </TableCell>
          <TableCell>{asset.contentType ?? "未记录"}</TableCell>
          <TableCell>{asset.byteSize === undefined ? "未记录" : `${asset.byteSize} 字节`}</TableCell>
          <TableCell><Badge variant={(asset.status === "ok" || asset.status === "on_demand") ? "secondary" : "destructive"}>{statusLabels[asset.status]}</Badge></TableCell>
          {missing && <TableCell>{frozenMissing.has(asset.md5ext) ? "当时缺失" : "无缺件记录"}</TableCell>}
        </TableRow>
      );})}</TableBody>
    </Table>}
    {pages > 1 && <Pagination aria-label="文件分页"><PaginationContent>
      <PaginationItem><PaginationPrevious aria-label="上一页" {...pageLink(currentPage - 1)} /></PaginationItem>
      {shortcuts.map((number, i) => <Fragment key={number}>
        {i > 0 && number > shortcuts[i - 1] + 1 && <PaginationItem><PaginationEllipsis /></PaginationItem>}
        <PaginationItem><PaginationLink isActive={number === currentPage} aria-label={`第 ${number+1} 页`} {...pageLink(number)}>{number+1}</PaginationLink></PaginationItem>
      </Fragment>)}
      <PaginationItem><PaginationNext aria-label="下一页" {...pageLink(currentPage + 1)} /></PaginationItem>
    </PaginationContent></Pagination>}
  </section>;
}
