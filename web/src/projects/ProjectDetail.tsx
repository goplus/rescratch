import { useQuery } from "@tanstack/react-query";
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
  ["views", "浏览量"],
  ["loves", "喜欢"],
  ["favorites", "收藏"],
  ["remixes", "改编"],
  ["comments", "评论数"],
] as const;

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
          <h1>作品未收录</h1>
          <p>归档中没有找到 ID 为 {projectId} 的作品。</p>
        </section>
      );
    }
    return <RequestFailure error={query.error} retry={() => void query.refetch()} />;
  }

  const { data: project, source } = query.data;
  const version = project.currentVersion;
  return (
    <article className="project-detail">
      <header className="detail-heading">
        <DataSource source={source} />
        <h1>{projectTitle(project.title)}</h1>
        <p className="detail-meta">作品 #{project.projectId} · {project.authorUsername || "作者未知"}</p>
        <p>上游状态 · {statusLabels[project.status]}</p>
      </header>

      <section className="detail-section">
        <h2>当前版本</h2>
        {version ? (
          <dl className="detail-facts">
            <div><dt>归档状态</dt><dd>{version.complete ? "完整" : "不完整"}</dd></div>
            <div><dt>文件格式</dt><dd>{formatLabels[version.format] ?? version.format}</dd></div>
            <div><dt>源码大小</dt><dd>{version.byteSize} 字节</dd></div>
            <div><dt>引用素材</dt><dd>{version.assetCount} 个</dd></div>
            <div><dt>缺少素材</dt><dd>{version.missingAssetCount} 个</dd></div>
            <div className="version-id"><dt>版本 ID（SHA-256）</dt><dd><code>{version.versionId}</code></dd></div>
          </dl>
        ) : <p>尚未归档源码。</p>}
      </section>

      <section className="detail-section">
        <h2>互动指标</h2>
        {project.metrics ? (
          <dl className="detail-facts">
            {metrics.map(([key, label]) => (
              <div key={key}><dt>{label}</dt><dd>{project.metrics?.[key] ?? "未知"}</dd></div>
            ))}
          </dl>
        ) : <p>尚无互动数据。</p>}
      </section>

      {project.description && (
        <section className="detail-section">
          <h2>作品介绍</h2>
          <p className="detail-copy">{project.description}</p>
        </section>
      )}
      {project.instructions && (
        <section className="detail-section">
          <h2>操作说明</h2>
          <p className="detail-copy">{project.instructions}</p>
        </section>
      )}
    </article>
  );
}
