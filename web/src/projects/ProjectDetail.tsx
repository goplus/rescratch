import { HistoryFacts, useProjectHistory, VersionSelector } from "./ProjectHistory";
import { VersionAssets } from "./VersionAssets";
import { ChartLine, Check, Copy } from "lucide-react";
import { Button } from "../components/ui/button";
import { Accordion, AccordionItem, AccordionTrigger, AccordionContent } from "../components/ui/accordion";
import { Card, CardHeader, CardTitle, CardContent } from "../components/ui/card";
import { type MouseEvent, useEffect, useId, useRef, useState } from "react";
import { metrics, formatDate } from "./projectDisplay";
import { useQuery } from "@tanstack/react-query";

import { ArchiveImage } from "./ArchiveImage";
import { AuthorIdentity } from "./GalleryMedia";
import { ProjectTrends, type TrendMetric } from "./ProjectTrends";
import { ProjectComments } from "./ProjectComments";
import { ProjectThumb } from "../ProjectThumb";
import { ApiError, getHistory, getVersionAssets, getProject } from "./api";
import { DataSource, RequestFailure, projectTitle, statusLabels } from "./presentation";

const formatLabels: Record<string, string> = {
  scratch3_json: "Scratch 3 · JSON",
  scratch2_json: "Scratch 2 · JSON",
  sb2_zip: "Scratch 2 · SB2 压缩包",
  scratch1_binary: "Scratch 1.x · 二进制文件",
  unknown: "未知",
};

function detailPath(base: string, files: boolean, historyId?: string, versionId?: string) {
  const suffix = files ? "" : "/info";
  if (historyId) return `${base}/history/${historyId}${suffix}`;
  if (versionId) return `${base}/versions/${versionId}${suffix}`;
  return files ? `${base}/history` : base;
}

export function ProjectDetail({ projectId, navigate, historyId, versionId, files, insight }: { insight?: TrendMetric; projectId: string; navigate: (path: string) => void; historyId?: string; versionId?: string; files: boolean }) {
  const [copyStatus, setCopyStatus] = useState("");
  const copied = copyStatus === "已复制";
  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setCopyStatus(""), 2000);
    return () => window.clearTimeout(timer);
  }, [copied]);
  const query = useQuery({
    queryKey: ["project", projectId],
    queryFn: ({ signal }) => getProject(projectId, signal),
  });
  const history = useProjectHistory(projectId, query.isSuccess && !insight);
  const historical = useQuery({
    queryKey: ["project-history-event", projectId, historyId],
    queryFn: ({signal}) => getHistory(projectId, historyId!, signal),
    enabled: Boolean(historyId),
  });
  const snapshot = historical.data?.data;
  const sourceId = snapshot?.event.versionId ?? versionId;
  const selectedVersion = useQuery({
    queryKey: ["project-version-assets", projectId, sourceId, historyId],
    queryFn: ({signal}) => getVersionAssets(projectId, sourceId!, signal, historyId),
    enabled: Boolean(sourceId),
  });
  if (query.isPending) {
    return <p className="query-state" role="status">正在读取作品详情…</p>;
  }
  if (query.isError) {
    if (query.error instanceof ApiError && query.error.code === "PROJECT_NOT_FOUND") {
      return (
        <section className="query-state">
          <h2>作品未收录</h2>
          <DataSource source={query.error.source} />
          <p>归档中没有找到 ID 为 {projectId} 的作品。</p>
        </section>
      );
    }
    return <RequestFailure error={query.error} retry={() => void query.refetch()} />;
  }

  const { data: current, source } = query.data;
  const base = `/projects/${projectId}`;
  const latestCapture = historyId || versionId ? undefined : history.latestEvent;
  const selector = <VersionSelector history={history} currentVersionId={current.currentVersion?.versionId}
    historyId={historyId} versionId={versionId} selectedEvent={snapshot?.event}
    onSelect={id => navigate(detailPath(base, files, id))} />;
  function followDetailLink(event: MouseEvent<HTMLAnchorElement>) {
    if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    navigate(event.currentTarget.pathname);
  }
  if (historyId && historical.error instanceof ApiError && historical.error.code === "HISTORY_NOT_FOUND") {
    return <section className="query-state">
      <p role="alert">找不到这条采集记录。请返回历史列表查看最新记录。</p>
      <a href={base + "/history"}>返回历史列表</a>
    </section>;
  }
  if (historyId && !snapshot) return <>{selector}{historical.isError ?
    <><RequestFailure error={historical.error} retry={() => void historical.refetch()} /><a href={base + "/history"}>返回历史列表</a></> :
    <p role="status">正在读取历史记录…</p>}</>;
  const project = snapshot ? { ...current, title: snapshot.attributes?.title, thumbnailPath: snapshot.attributes?.thumbnailPath,
    description: snapshot.attributes?.description, instructions: snapshot.attributes?.instructions, metrics: snapshot.metrics } : current;
  const useCurrentCover = Boolean(snapshot && !project.thumbnailPath && current.thumbnailPath);
  const version = sourceId ? selectedVersion.data?.data.version : current.currentVersion;
  const hash = snapshot?.event.versionId ?? version?.versionId;
  const modifiedAt = snapshot ? snapshot.event.sourceModifiedAt : version?.sourceModifiedAt;
  const missingCount = snapshot ? snapshot.missingAssets?.length : version?.missingAssetCount;
  const captureTimes = [
    ["镜像首次收录", project.firstSeenAt],
    ["首次观察到此版本", version?.firstObservedAt],
    ["本次采集", snapshot?.event.observedAt],
    ["镜像最近观察", project.lastObservedAt === latestCapture?.observedAt ? undefined : project.lastObservedAt],
    ["互动指标采集于", project.metrics?.observedAt],
  ] as const;
  const fileVersionId = sourceId ?? version?.versionId;
  const parent = project.remixParentId;
  const root = project.remixRootId;

  return (
    <article className="batch-detail">
      <header className="batch-detail-header">
        <div className="batch-identity">
          <span className="identity-thumb">
            <ArchiveThumb path={project.thumbnailPath ?? current.thumbnailPath} title={project.title} />
          </span>
          <div className="batch-identity-copy">
            <h1>{snapshot && project.title === undefined ? "当时未记录标题" : projectTitle(project.title)}</h1>
            <p className="project-byline">
              <AuthorIdentity username={project.authorUsername} userId={project.authorId} avatarPath={project.authorAvatarPath} />
              <span aria-hidden="true">·</span> #{project.projectId}
            </p>
            {snapshot && !project.thumbnailPath && <small>{useCurrentCover ? "当前作品封面（当时未记录）" : "当时未记录封面"}</small>}
            {versionId && <p>作品信息来自当前归档。选择采集记录可查看当时的作品信息。</p>}
            {(parent || root) && <p>{parent && parent !== root ? <>改编自作品 <SourceId id={parent} />{root && <> · 原作 <SourceId id={root} /></>}</> : <>改编自原作 <SourceId id={(root ?? parent)!} /></>}</p>}
          </div>
        </div>
        <div className="batch-header-actions">
          <div className="detail-action-row">
            {project.metrics ? (
              <dl className="batch-stats" aria-label="归档互动统计">
                {metrics.map(([key, label, Icon]) => (
                  <div key={key}><dt><Icon />{label}</dt><dd data-unknown={project.metrics?.[key] === undefined}>{formatCount(project.metrics?.[key])}</dd></div>
                ))}
              </dl>
            ) : <span>互动数据尚未采集。</span>}
          </div>
          <DataSource source={source} />
        </div>
      </header>
      <div className="project-tab-row">{!insight && selector}
      <nav className="project-sections" aria-label="作品导航">
        {(["作品信息", "版本与文件"] as const).map((label, index) => {
          const href = detailPath(base, Boolean(index), historyId, versionId) + window.location.search;
          return <a key={label} href={href} aria-current={!insight && files === Boolean(index) ? "page" : undefined}
            onClick={followDetailLink}>{label}</a>;
        })}
        {project.status === "active" && !historyId && !versionId &&
          <a className="insights-link" href={base + "/insights/views" + window.location.search}
            aria-current={insight ? "page" : undefined} onClick={followDetailLink}>
            <ChartLine size={16} aria-hidden="true" />洞察
          </a>}
      </nav>
      </div>
      {insight ? (project.status === "active"
        ? <ProjectTrends key={projectId} projectId={projectId} metric={insight} onNavigate={followDetailLink} />
        : <p>此作品暂不提供互动趋势。</p>)
        : files ? (fileVersionId ? <VersionAssets key={historyId ?? fileVersionId} projectId={projectId} versionId={fileVersionId} historyId={historyId} missing={snapshot?.missingAssets ?? undefined} /> : <p>尚未归档源码。</p>) : <div className="batch-overview">
        <Accordion className="overview-accordion" type="multiple" defaultValue={["description", "instructions"]}>
          {([["description", "作品介绍"], ["instructions", "使用说明"]] as const).map(([field, title]) => (
            <AccordionItem key={field} value={field}>
              <AccordionTrigger>{title}</AccordionTrigger>
              <AccordionContent><ProjectProse text={project[field]?.trim() || (project[field] === undefined ? "未记录" : `暂无${title}`)} /></AccordionContent>
            </AccordionItem>
          ))}
        </Accordion>
        <aside className="batch-facts" aria-labelledby="archive-facts-title">
          <Card size="sm">
            <CardHeader><CardTitle role="heading" aria-level={2} id="archive-facts-title">归档信息</CardTitle></CardHeader>
            <CardContent>
              <dl>
                <div><dt>{snapshot ? "当前上游状态" : "上游状态"}</dt><dd>{statusLabels[project.status]}</dd></div>
              </dl>
              <dl>
                {(snapshot || version || !sourceId) && <div><dt>{snapshot ? "当时版本" : versionId ? "所选版本" : "当前版本"}</dt><dd>{snapshot ? (snapshot.event.observedComplete === null ? "完整性未知" : snapshot.event.observedComplete ? "源码完整" : "源码不完整") : version ? (version.complete ? "源码完整" : `源码不完整（缺 ${version.missingAssetCount} 件）`) : "尚未归档源码。"}</dd></div>}
                {version && <>
                  <div><dt>文件格式</dt><dd>{formatLabels[version.format] ?? version.format}</dd></div>
                  <div><dt>源码大小</dt><dd>{version.byteSize} 字节</dd></div>
                  <div><dt>引用素材</dt><dd>{version.assetCount} 个</dd></div>
                </>}
                {modifiedAt && <div><dt>上游修改于</dt><dd>{formatDate(modifiedAt)}</dd></div>}
                {missingCount !== undefined && <div><dt>{snapshot ? "当时缺少素材" : "缺少素材"}</dt><dd>{missingCount} 个</dd></div>}
                {hash && <div className="archive-hash">
                    <dt>SHA-256
                      <Button type="button" variant="ghost" size="icon-sm"
                        aria-label={copied ? "已复制 SHA-256" : "复制完整 SHA-256"}
                        title={copied ? "已复制" : "复制完整 SHA-256"}
                        onClick={async () => {
                          try { await navigator.clipboard.writeText(hash); setCopyStatus("已复制"); }
                          catch { setCopyStatus("复制失败，请选中下方的 SHA-256 手动复制"); }
                        }}>
                        {copied ? <Check /> : <Copy />}
                      </Button>
                    </dt>
                    <dd><code>{hash}</code>
                      <small role="status" className={copied || !copyStatus ? "sr-only" : "hash-copy-error"}>{copyStatus}</small>
                    </dd>
                </div>}
              </dl>
              {sourceId && selectedVersion.isPending && <p role="status">正在读取源码版本…</p>}
              {sourceId && selectedVersion.isError && <RequestFailure error={selectedVersion.error} retry={() => void selectedVersion.refetch()} />}
              <dl>
                <div><dt>作品创建</dt><dd>{formatDate(project.createdAt)}</dd></div>
                <div><dt>作品公开</dt><dd>{formatDate(project.sharedAt)}</dd></div>
                {latestCapture && <div>
                  <dt>最近一次采集</dt>
                  <dd><a className="underline underline-offset-2"
                    href={detailPath(base, false, latestCapture.historyId) + window.location.search}
                    aria-label={`查看最近一次采集，${formatDate(latestCapture.observedAt)}`} onClick={followDetailLink}>
                    <time dateTime={latestCapture.observedAt}>{formatDate(latestCapture.observedAt)}</time>
                  </a></dd>
                </div>}
                {captureTimes.map(([label, time], index) =>
                  time && captureTimes.findIndex(([, value]) => value === time) === index &&
                    <div key={label}><dt>{label}</dt><dd>{formatDate(time)}</dd></div>
                )}
              </dl>
              {snapshot && <HistoryFacts snapshot={snapshot} />}
            </CardContent>
          </Card>
        </aside>
      </div>}
      {!insight && !files && !historyId && !versionId && project.status === "active" &&
        <ProjectComments key={projectId} projectId={projectId} />}
    </article>
  );
}

function ProjectProse({ text }: { text: string }) {
  // Scratch descriptions are plain text. Keep author wording and single line breaks.
  const paragraphs = text.replace(/\r\n?/g, "\n").split(/\n[ \t]*\n(?:[ \t]*\n)*/);
  const id = useId();
  const preview = useRef<HTMLDivElement>(null);
  const [expanded, setExpanded] = useState(false);
  const [overflow, setOverflow] = useState(false);
  useEffect(() => {
    const element = preview.current;
    if (!element || expanded) return;
    const observer = new ResizeObserver(() => setOverflow(element.scrollHeight > element.clientHeight));
    observer.observe(element);
    if (element.firstElementChild) observer.observe(element.firstElementChild);
    return () => observer.disconnect();
  }, [expanded, text]);
  return <><div id={id} ref={preview} className="project-prose-preview" data-expanded={expanded}>
    <div className="project-prose">{paragraphs.map((paragraph, index) => {
    const lines = paragraph.split("\n");
    const heading = lines[0].trim();
    if (/^[\p{L}][^:：]{0,48}[:：]$/u.test(heading)) {
      return <div key={index}><h4>{heading}</h4>{lines.length > 1 && <p>{lines.slice(1).join("\n")}</p>}</div>;
    }
    return <p key={index}>{paragraph}</p>;
  })}</div></div>
    {(expanded || overflow) && <button type="button" className="batch-copy-toggle" aria-controls={id}
      aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>{expanded ? "收起全文" : "展开全文"}</button>}
  </>;
}

function formatCount(value?: string) {
  return value === undefined ? "未记录" : BigInt(value).toLocaleString("en-US");
}

function SourceId({ id }: { id: string }) {
  return <a href={`/projects/${id}`}>#{id}</a>;
}

export function ArchiveThumb({ path, title }: { path?: string; title?: string }) {
  return <ArchiveImage className="archive-thumb" path={path} fallback={<ProjectThumb title={title} size={48} />} />;
}
