import { useEffect, useId, useRef, useState } from "react";
import { IconBookmark, IconEye, IconHeart, IconRemix } from "../icons";
import { useQuery } from "@tanstack/react-query";
import { ProjectThumb } from "../ProjectThumb";
import { ApiError, getProject } from "./api";
import { DataSource, RequestFailure, projectTitle, statusLabels } from "./presentation";

const formatLabels: Record<string, string> = {
  scratch3_json: "Scratch 3 · JSON",
  scratch2_json: "Scratch 2 · JSON",
  sb2_zip: "Scratch 2 · SB2 压缩包",
  scratch1_binary: "Scratch 1.x · 二进制文件",
  unknown: "未知",
};

const metrics = [
  ["views", "浏览量", IconEye],
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
  ["remixes", "改编", IconRemix],
] as const;

const dateFormat = new Intl.DateTimeFormat("zh-CN", { dateStyle: "medium", timeStyle: "short", hour12: false });

function formatDate(value?: string) {
  const timestamp = Date.parse(value ?? "");
  return Number.isFinite(timestamp) ? dateFormat.format(timestamp) : "—";
}

export function ProjectDetail({ projectId }: { projectId: string }) {
  const query = useQuery({
    queryKey: ["project", projectId],
    queryFn: ({ signal }) => getProject(projectId, signal),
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

  const { data: project, source } = query.data;
  const version = project.currentVersion;
  const author = project.authorUsername?.trim();

  return (
    <article className="batch-detail">
      <header className="batch-detail-header">
        <div className="batch-identity">
          <ProjectThumb title={project.title} size={36} />
          <div className="batch-identity-copy">
            <h1>{projectTitle(project.title)}</h1>
            <p>{author ? `@${author}` : "作者未记录"} <span aria-hidden="true">·</span> #{project.projectId}</p>
          </div>
        </div>
        <div className="batch-header-actions">
          {project.metrics ? (
            <dl className="batch-stats" aria-label="归档互动统计">
              {metrics.map(([key, label, Icon]) => (
                <div key={key}><dt><Icon />{label}</dt><dd>{project.metrics?.[key] ?? "未知"}</dd></div>
              ))}
              <div><dt>评论数</dt><dd>{project.metrics.comments ?? "未知"}</dd></div>
            </dl>
          ) : <span>尚无互动数据。</span>}
          <DataSource source={source} />
        </div>
      </header>
      <div className="batch-overview">
        <div className="batch-copy">
          <OverviewText title="作品介绍" text={project.description ?? ""} />
          <OverviewText title="使用说明" text={project.instructions ?? ""} />
        </div>
        <aside className="batch-facts" aria-labelledby="archive-facts-title">
          <h2 id="archive-facts-title">归档信息</h2>
          <dl>
            <div><dt>上游状态</dt><dd>{statusLabels[project.status]}</dd></div>
            <div><dt>创建于</dt><dd>{formatDate(project.createdAt)}</dd></div>
            <div><dt>公开于</dt><dd>{formatDate(project.sharedAt)}</dd></div>
            <div><dt>最近观察</dt><dd>{formatDate(project.lastObservedAt)}</dd></div>
          </dl>
          <dl>
            <div><dt>当前版本</dt><dd>{version ? (version.complete ? "完整" : "不完整") : "尚未归档源码。"}</dd></div>
            {version && <>
              <div><dt>文件格式</dt><dd>{formatLabels[version.format] ?? version.format}</dd></div>
              <div><dt>源码大小</dt><dd>{version.byteSize} 字节</dd></div>
              <div><dt>引用素材</dt><dd>{version.assetCount} 个</dd></div>
              <div><dt>缺少素材</dt><dd>{version.missingAssetCount} 个</dd></div>
              <div><dt>SHA-256</dt><dd><code>{version.versionId}</code></dd></div>
            </>}
          </dl>
        </aside>
      </div>
    </article>
  );
}

function OverviewText({ title, text }: { title: string; text: string }) {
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
