import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { getTrends, type TrendDays, type TrendPoint } from "./api";
import { RequestFailure } from "./presentation";
import { formatDate } from "./projectDisplay";
import "./trends.css";

const series = [["loves", "点赞"], ["favorites", "收藏"], ["views", "浏览量"]] as const;

function TrendChart({ metric, points }: { metric: typeof series[number]; points: TrendPoint[] }) {
  const [key, label] = metric;
  const values = points.map(point => point[key] === null ? null : BigInt(point[key]));
  const samples = values.filter(value => value !== null);
  const latest = points.filter(point => point[key] !== null).at(-1);
  if (!latest) return <figure><figcaption>{label}</figcaption><p>暂无采样</p></figure>;

  const low = samples.reduce((a, b) => a < b ? a : b);
  const high = samples.reduce((a, b) => a > b ? a : b);
  const x = (index: number) => 5 + 290 * index / (points.length - 1);
  const y = (value: bigint) => high === low ? 40 : 74 - 68 * Number(value - low) / Number(high - low);
  return <figure data-metric={key}>
    <figcaption>{label}<strong>{samples.at(-1)?.toLocaleString("zh-CN")}</strong>
      <time>{latest.date}</time>
    </figcaption>
    <svg viewBox="0 0 300 80" role="img" aria-label={`${label}每日总数`}>
      {values.map((value, index) => {
        if (value === null) return null;
        const previous = values[index - 1];
        const point = points[index];
        return <g key={point.date}>
          {previous != null && <line x1={x(index - 1)} y1={y(previous)} x2={x(index)} y2={y(value)} />}
          <circle cx={x(index)} cy={y(value)} r={points.length > 30 ? 1.6 : 3} />
          <rect x={x(index) - 145 / (points.length - 1)} width={290 / (points.length - 1)} height="80" fill="transparent">
            <title>{`${formatDate(point.sampledAt ?? undefined)}（上海时间） · ${label} ${value.toLocaleString("zh-CN")}`}</title>
          </rect>
        </g>;
      })}
    </svg>
    <div className="trend-axis"><span>{points[0].date.slice(5)}</span><span>{points[points.length - 1].date.slice(5)}</span></div>
  </figure>;
}

export function ProjectTrends({ projectId }: { projectId: string }) {
  const [days, setDays] = useState<TrendDays>(7);
  const query = useQuery({
    queryKey: ["project-trends", projectId, days],
    queryFn: ({ signal }) => getTrends(projectId, days, signal),
  });
  return <section className="project-trends" aria-labelledby="trends-title">
    <div className="trend-toolbar">
      <h2 id="trends-title">互动趋势</h2>
      <div role="group" aria-label="趋势时间范围">
        {([7, 30, 90] as const).map(range => <button key={range} type="button" aria-pressed={days === range}
          onClick={() => setDays(range)}>近 {range} 天</button>)}
      </div>
    </div>
    {query.isPending && <p role="status">正在读取趋势…</p>}
    {query.isError && <RequestFailure error={query.error} retry={() => void query.refetch()} />}
    {query.data && <div className="trend-grid">
      {series.map(metric => <TrendChart key={metric[0]} metric={metric} points={query.data.data.points} />)}
    </div>}
  </section>;
}
