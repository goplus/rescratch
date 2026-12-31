import { useEffect, useState } from "react";
import type { ProjectListItem, ProjectVersion } from "./api";
import { ArchiveImage } from "./ArchiveImage";
import { AuthorIdentity, CoverFallback } from "./GalleryMedia";
import { projectTitle, statusLabels } from "./presentation";
import { ProjectStats } from "./ProjectStats";
import "./project-results.css";

interface ResultsProps {
  items: ProjectListItem[];
  view: "gallery" | "table";
  sort: "id" | "observed";
  search: string;
  onClear: () => void;
}

const fullDate = new Intl.DateTimeFormat("zh-CN", {
  dateStyle: "long", timeStyle: "short", hourCycle: "h23",
});

function ObservedTime({ value, relativeTo }: { value?: string; relativeTo?: number }) {
  const timestamp = value ? Date.parse(value) : NaN;
  if (!Number.isFinite(timestamp)) return <span title="最近观察时间未记录">—</span>;
  const absolute = fullDate.format(timestamp);
  if (relativeTo === undefined) return <time dateTime={value}>{absolute}</time>;

  const diff = relativeTo - timestamp;
  const minutes = Math.floor(Math.abs(diff) / 60_000);
  const suffix = diff >= 0 ? "前" : "后";
  let label = "刚刚";
  if (minutes >= 1440) label = `${Math.floor(minutes / 1440)} 天${suffix}`;
  else if (minutes >= 60) label = `${Math.floor(minutes / 60)} 小时${suffix}`;
  else if (minutes > 0) label = `${minutes} 分钟${suffix}`;
  return <time dateTime={value} title={absolute}>{label}</time>;
}

function SourceTag({ version }: { version?: ProjectVersion }) {
  if (!version) return <span className="gallery-tag" data-status="neutral">尚未归档</span>;
  if (version.onDemand) return <span className="gallery-tag">已存源码</span>;
  if (version.complete) return <span className="gallery-tag" data-status="active">完整</span>;
  return <span className="gallery-tag" data-status="partial">缺 {version.missingAssetCount} 个素材</span>;
}

function StatusTag({ status }: { status: ProjectListItem["status"] }) {
  return <span className="gallery-tag" data-status={status}>{statusLabels[status]}</span>;
}

function WorkCard({ project, search, now }: { project: ProjectListItem; search: string; now: number }) {
  const title = projectTitle(project.title);
  const version = project.currentVersion;
  const showSource = !version || (!version.complete && !version.onDemand);
  const href = `/projects/${project.projectId}${search}`;
  return (
    <article className="gallery-card">
      <a className="gallery-cover-wrap" href={href} aria-label={title} tabIndex={-1}>
        <ArchiveImage className="gallery-archive-cover" path={project.thumbnailPath} fallback={<CoverFallback projectId={project.projectId} title={project.title}
          unavailable={project.status === "gone"} />} />
        {(project.status !== "active" || showSource) && <div className="gallery-card-tags">
          {project.status !== "active" && <StatusTag status={project.status} />}
          {showSource && <SourceTag version={version} />}
        </div>}
      </a>
      <div className="gallery-card-body">
        <h2 title={title}><a href={href}>{title}</a></h2>
        <div className="gallery-card-author">
          <AuthorIdentity username={project.authorUsername} userId={project.authorId} avatarPath={project.authorAvatarPath} />
        </div>
        <ProjectStats metrics={project.metrics} compact />
        <div className="gallery-card-foot">
          <ObservedTime value={project.lastObservedAt} relativeTo={now} />
          <span className="gallery-card-id" title={`作品 ID ${project.projectId}，${project.versionCount} 个版本`}>
            #{project.projectId} · {project.versionCount} 个版本
          </span>
        </div>
      </div>
    </article>
  );
}

export function WorkGrid({ items, search }: Pick<ResultsProps, "items" | "search">) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 60_000);
    return () => window.clearInterval(timer);
  }, []);
  return <div className="gallery-grid">{items.map(project =>
    <WorkCard key={project.projectId} project={project} search={search} now={now} />)}</div>;
}

function WorkTable({ items, sort, search }: Pick<ResultsProps, "items" | "sort" | "search">) {
  return (
    <div className="gallery-table-wrap" role="region" aria-label="作品表格，可横向滚动" tabIndex={0}>
      <table className="gallery-table" aria-label="作品查询结果">
        <thead><tr>
          <th scope="col" aria-sort={sort === "id" ? "ascending" : undefined}>作品 ID{sort === "id" && " ↑"}</th>
          <th scope="col">作品</th>
          <th scope="col">版本数</th>
          <th scope="col">上游状态</th>
          <th scope="col">当前源码</th>
          <th scope="col" aria-sort={sort === "observed" ? "descending" : undefined}>最近观察{sort === "observed" && " ↓"}</th>
        </tr></thead>
        <tbody>{items.map(project => {
          const title = projectTitle(project.title);
          return <tr key={project.projectId}>
            <td className="gallery-table-id">{project.projectId}</td>
            <td>
              <a className="gallery-table-link" href={`/projects/${project.projectId}${search}`} title={title}>
                <ArchiveImage className="gallery-table-thumb" path={project.thumbnailPath}
                  fallback={<span className="gallery-table-thumb" aria-hidden="true">{Array.from(title)[0]}</span>} />
                <strong>{title}</strong>
              </a>
              <div className="gallery-table-author">
                <AuthorIdentity username={project.authorUsername} userId={project.authorId} avatarPath={project.authorAvatarPath} />
              </div>
              <ProjectStats metrics={project.metrics} compact />
            </td>
            <td className="gallery-table-id">{project.versionCount}</td>
            <td><StatusTag status={project.status} /></td>
            <td><SourceTag version={project.currentVersion} /></td>
            <td><ObservedTime value={project.lastObservedAt} /></td>
          </tr>;
        })}</tbody>
      </table>
    </div>
  );
}

export function GallerySkeleton() {
  return <div className="gallery-grid" aria-label="正在查询作品" role="status">
    {Array.from({ length: 4 }, (_, index) => <div className="gallery-card gallery-skeleton" key={index} aria-hidden="true">
      <div className="gallery-cover-wrap" />
      <div className="gallery-card-body">
        <div className="gallery-skeleton-title" />
        <div className="gallery-skeleton-author" />
        <div className="gallery-card-foot"><div className="gallery-skeleton-meta" /></div>
      </div>
    </div>)}
  </div>;
}

export function ProjectResults({ items, view, sort, search, onClear }: ResultsProps) {
  if (!items.length) return (
    <div className="gallery-empty">
      <svg aria-hidden="true" viewBox="0 0 64 64" fill="none" stroke="currentColor"
        strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round">
        <path d="m12 18-3 1a4 4 0 0 0-3 5l5 25a4 4 0 0 0 5 3l20-4" />
        <rect x="15" y="12" width="36" height="31" rx="4" />
        <path d="m20 35 8-9 7 6 5-5 6 6" /><circle cx="40" cy="20" r="2" />
        <circle cx="47" cy="45" r="7" /><path d="m52 50 6 6" />
      </svg>
      <p>没有符合条件的作品</p>
      <button type="button" onClick={onClear}>清除筛选</button>
    </div>
  );
  if (view === "table") return <WorkTable items={items} sort={sort} search={search} />;
  return <WorkGrid items={items} search={search} />;
}
