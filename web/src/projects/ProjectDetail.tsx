import { HistoryFacts, VersionSelector } from "./ProjectHistory";
import { VersionAssets } from "./VersionAssets";
import { Check, Copy } from "lucide-react";
import { Button } from "../components/ui/button";
import { Accordion, AccordionItem, AccordionTrigger, AccordionContent } from "../components/ui/accordion";
import { Card, CardHeader, CardTitle, CardContent } from "../components/ui/card";
import { useEffect, useId, useRef, useState } from "react";
import { metrics, formatDate } from "./projectDisplay";
import { useQuery } from "@tanstack/react-query";

import { ArchiveImage } from "./ArchiveImage";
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

export function ProjectDetail({ projectId, navigate, historyId, versionId, files }: { projectId: string; navigate: (path: string) => void; historyId?: string; versionId?: string; files: boolean }) {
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

  const historical = useQuery({
    queryKey: ["project-history-event", projectId, historyId],
    queryFn: ({signal}) => getHistory(projectId, historyId!, signal),
    enabled: Boolean(historyId),
  });
  const snapshot = historical.data?.data;
  const sourceId = snapshot?.event.versionId ?? versionId;
  const selectedVersion = useQuery({
    queryKey: ["project-version-assets", projectId, sourceId],
    queryFn: ({signal}) => getVersionAssets(projectId, sourceId!, signal),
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
  const filePath = historyId ? `${base}/history/${historyId}` : versionId ? `${base}/versions/${versionId}` : `${base}/history`;
  const overviewPath = historyId || versionId ? filePath + "/info" : base;
  const selector = <VersionSelector currentVersionId={current.currentVersion?.versionId} projectId={projectId} historyId={historyId}
    versionId={versionId === current.currentVersion?.versionId ? undefined : versionId}
    metadata={sourceId ? selectedVersion.data?.data.version : current.currentVersion}
    navigate={to => navigate(files ? to : to === base + "/history" ? base : to + "/info")} />;
  if (historyId && !snapshot) return <>{selector}{historical.isError ?
    <><RequestFailure error={historical.error} retry={() => void historical.refetch()} /><a href={base + "/history"}>返回历史列表</a></> :
    <p role="status">正在读取历史记录…</p>}</>;
  const project = snapshot ? { ...current, title: snapshot.attributes?.title, thumbnailPath: snapshot.attributes?.thumbnailPath ?? current.thumbnailPath,
    description: snapshot.attributes?.description, instructions: snapshot.attributes?.instructions, metrics: snapshot.metrics } : current;
  const version = sourceId ? selectedVersion.data?.data.version : current.currentVersion;
  const captureTimes = [
    ["镜像首次收录", project.firstSeenAt],
    ["首次观察到此版本", version?.firstObservedAt],
    ["本次采集", snapshot?.event.observedAt],
    ["镜像最近观察", project.lastObservedAt],
    ["互动指标采集于", project.metrics?.observedAt],
  ] as const;
  const fileVersionId = sourceId ?? version?.versionId;
  const parent = project.remixParentId;
  const root = project.remixRootId;
  const author = project.authorUsername?.trim();

  return (
    <article className="batch-detail">
      <header className="batch-detail-header">
        <div className="batch-identity">
          <span className="identity-thumb" title={snapshot && !snapshot.attributes?.thumbnailPath && current.thumbnailPath ? "该次采集未保存封面，显示当前作品封面" : undefined}>
            <ArchiveThumb path={project.thumbnailPath} title={project.title} />
          </span>
          <div className="batch-identity-copy">
            <h1>{snapshot && project.title === undefined ? "当时未记录标题" : projectTitle(project.title)}</h1>
            <p>{author ? `@${author}` : "作者未记录"} <span aria-hidden="true">·</span> #{project.projectId}</p>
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
      <div className="project-tab-row">{selector}
      <nav className="project-sections" aria-label="作品导航">
        {(["作品信息", "版本与文件"] as const).map((label, index) => {
          const href = index ? filePath : overviewPath;
          return <a key={label} href={href} aria-current={files === Boolean(index) ? "page" : undefined}
            onClick={e => {
              if (e.button || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
              e.preventDefault();
              navigate(href);
            }}>{label}</a>;
        })}
      </nav>
      </div>
      {files ? (fileVersionId ? <VersionAssets key={historyId ?? fileVersionId} projectId={projectId} versionId={fileVersionId} missing={snapshot?.missingAssets} /> : <p>尚未归档源码。</p>) : <div className="batch-overview">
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
                <div><dt>{snapshot ? "当时版本" : "当前版本"}</dt><dd>{snapshot ? (snapshot.event.observedComplete ? "源码完整" : "源码不完整") : version ? (version.complete ? "源码完整" : `源码不完整（缺 ${version.missingAssetCount} 件）`) : "尚未归档源码。"}</dd></div>
                {version && <>
                  <div><dt>文件格式</dt><dd>{formatLabels[version.format] ?? version.format}</dd></div>
                  {(snapshot ? snapshot.event.sourceModifiedAt : version.sourceModifiedAt) && <div><dt>上游修改于</dt><dd>{formatDate(snapshot ? snapshot.event.sourceModifiedAt : version.sourceModifiedAt)}</dd></div>}
                  <div><dt>源码大小</dt><dd>{version.byteSize} 字节</dd></div>
                  <div><dt>引用素材</dt><dd>{version.assetCount} 个</dd></div>
                  <div><dt>{snapshot ? "当时缺少素材" : "缺少素材"}</dt><dd>{snapshot ? snapshot.missingAssets.length : version.missingAssetCount} 个</dd></div>
                  <div className="archive-hash">
                    <dt>SHA-256
                      <Button type="button" variant="ghost" size="icon-sm"
                        aria-label={copied ? "已复制 SHA-256" : "复制完整 SHA-256"}
                        title={copied ? "已复制" : "复制完整 SHA-256"}
                        onClick={async () => {
                          try { await navigator.clipboard.writeText(version.versionId); setCopyStatus("已复制"); }
                          catch { setCopyStatus("复制失败，请选中下方的 SHA-256 手动复制"); }
                        }}>
                        {copied ? <Check /> : <Copy />}
                      </Button>
                    </dt>
                    <dd><code>{version.versionId}</code>
                      <small role="status" className={copied || !copyStatus ? "sr-only" : "hash-copy-error"}>{copyStatus}</small>
                    </dd>
                  </div>
                </>}
              </dl>
              <dl>
                <div><dt>作品创建</dt><dd>{formatDate(project.createdAt)}</dd></div>
                <div><dt>作品公开</dt><dd>{formatDate(project.sharedAt)}</dd></div>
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
  const project = useQuery({ queryKey: ["project", id], queryFn: ({ signal }) => getProject(id, signal), retry: false });
  return project.isSuccess ? <a href={`/projects/${id}`}>#{id}</a> : <>#{id}</>;
}

export function ArchiveThumb({ path, title }: { path?: string; title?: string }) {
  return <ArchiveImage className="archive-thumb" path={path} fallback={<ProjectThumb title={title} size={48} />} />;
}

export function OverviewText({ title, text }: { title: string; text: string }) {
  const id = useId();
  const paragraph = useRef<HTMLParagraphElement>(null);
  const [expanded, setExpanded] = useState(false);
  const [overflow, setOverflow] = useState(false);
  const content = text.trim();

  useEffect(() => {
    const element = paragraph.current;
    if (!element || !content) return;
    const observer = new ResizeObserver(() => {
      const style = getComputedStyle(element);
      const maxHeight = parseFloat(style.getPropertyValue("--batch-preview-lines")) * parseFloat(style.lineHeight);
      setOverflow(element.getBoundingClientRect().height > maxHeight + 1);
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [content]);

  return (
    <section>
      <h2>{title}</h2>
      <div id={id} className="batch-copy-preview" data-expanded={expanded}>
        <p ref={paragraph} className={content ? undefined : "batch-copy-empty"}>{content || `暂无${title}`}</p>
      </div>
      {content && overflow && <button type="button" className="batch-copy-toggle" aria-expanded={expanded}
        aria-controls={id} aria-label={`${expanded ? "收起" : "展开"}${title}`}
        onClick={(event) => {
          const button = event.currentTarget;
          setExpanded(!expanded);
          if (expanded) requestAnimationFrame(() => {
            if (button.getBoundingClientRect().top < 0) button.scrollIntoView({ block: "center" });
          });
        }}>{expanded ? "收起全文" : "展开全文"}</button>}
    </section>
  );
}
