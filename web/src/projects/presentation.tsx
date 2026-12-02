import { ApiError, type ProjectStatus } from "./api";

export const statusLabels: Record<ProjectStatus, string> = {
  active: "可访问",
  gone: "已不可访问",
  error: "检查失败",
};

export function projectTitle(title?: string) {
  return title === undefined ? "标题未知" : title || "无标题作品";
}

export function DataSource({ source }: { source: string | null }) {
  return source === "fixture" ? <span className="fixture-note">离线样例数据</span> : null;
}

export function RequestFailure({ error, retry }: { error: Error; retry: () => void }) {
  return (
    <section className="query-state" role="alert">
      <h2>请求失败</h2>
      <p>{error instanceof ApiError && error.status >= 500 ? "查询服务暂时不可用。" : error.message}</p>
      {error instanceof ApiError && error.requestId && <p>请求 ID <code>{error.requestId}</code></p>}
      <button type="button" onClick={retry}>重试</button>
    </section>
  );
}
