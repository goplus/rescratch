import { useQuery } from "@tanstack/react-query";
import { listProjects, type ProjectFilters } from "./api";
import { DataSource, RequestFailure, projectTitle, statusLabels } from "./presentation";

export function ProjectList() {
  const params = new URLSearchParams(window.location.search);
  const q = params.get("q") ?? "";
  const status = params.get("status");
  const filters: ProjectFilters = {
    q,
    status: status === "active" || status === "gone" || status === "error" ? status : "",
    marker: params.get("marker") ?? "",
  };
  const query = useQuery({
    queryKey: ["projects", filters],
    queryFn: ({ signal }) => listProjects(filters, signal),
  });

  const page = query.data?.data;
  const nextPage = new URLSearchParams(params);
  if (page?.nextMarker) nextPage.set("marker", page.nextMarker);

  return (
    <>
      <header className="list-heading">
        <h1>作品目录</h1>
        <DataSource source={query.data?.source ?? null} />
      </header>
      <form className="filters" action="/" method="get" role="search">
        <label>查找作品
          <input type="search" name="q" defaultValue={q} placeholder="输入作品 ID 或标题" />
        </label>
        <label>上游状态
          <select name="status" defaultValue={filters.status}>
            <option value="">全部状态</option>
            {Object.entries(statusLabels).map(([value, label]) =>
              <option key={value} value={value}>{label}</option>)}
          </select>
        </label>
        <button className="primary" type="submit">查询</button>
      </form>
      {query.isPending && <p className="query-state" role="status">正在查询作品…</p>}
      {query.isError && <RequestFailure error={query.error} retry={() => void query.refetch()} />}
      {page && !query.isError && (page.items.length ? (
        <>
          <div className="results">
            <table>
              <caption>作品查询结果</caption>
              <thead><tr>
                <th scope="col">作品 / 作者</th><th scope="col">上游状态</th>
                <th scope="col">当前源码</th><th scope="col">版本数</th>
              </tr></thead>
              <tbody>{page.items.map(project => (
                <tr key={project.projectId}>
                  <td>
                    <a className="project-link" href={`/projects/${project.projectId}${window.location.search}`}>
                      {projectTitle(project.title)}
                    </a>
                    <small>#{project.projectId} · {project.authorUsername || "作者未知"}</small>
                  </td>
                  <td>{statusLabels[project.status]}</td>
                  <td>{!project.currentVersion ? "尚未归档" : project.currentVersion.complete
                    ? "完整" : `不完整（缺 ${project.currentVersion.missingAssetCount} 个素材）`}</td>
                  <td className="count">{project.versionCount}</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          <nav className="pagination" aria-label="作品列表分页">
            <span>本页 {page.items.length} 个作品</span>
            {filters.marker && <a href={firstPageUrl(params)}>回到首页</a>}
            {page.nextMarker && <a href={`/?${nextPage}`}>下一页 →</a>}
          </nav>
        </>
      ) : (
        <section className="query-state">
          <h2>没有找到作品</h2><p>可以更换作品 ID、标题或上游状态再查一次。</p>
          <a href="/">查看全部作品</a>
        </section>
      ))}
    </>
  );
}

function firstPageUrl(params: URLSearchParams) {
  const search = new URLSearchParams(params);
  search.delete("marker");
  return `/?${search}`;
}
