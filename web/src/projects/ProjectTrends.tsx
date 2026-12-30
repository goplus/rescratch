import { useQuery } from "@tanstack/react-query";
import { useId, useState } from "react";
import { IconBookmark, IconEye, IconHeart } from "../icons";
import { getTrends, type TrendDays, type TrendPoint } from "./api";
import { RequestFailure } from "./presentation";
import { formatDate } from "./projectDisplay";
import "./trends.css";

const series = [
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
  ["views", "浏览量", IconEye],
] as const;

function samplesFor(points: TrendPoint[], key: typeof series[number][0]) {
  return points.flatMap((point, index) => point[key] === null ? [] : [
    { index, value: BigInt(point[key]), sampledAt: point.sampledAt },
  ]);
}

function changeText(change: bigint) {
  return change > 0n ? `+${change.toLocaleString("zh-CN")}` : `−${(-change).toLocaleString("zh-CN")}`;
}

function TrendChart({ metric, points, samples }: {
  metric: typeof series[number];
  points: TrendPoint[];
  samples: ReturnType<typeof samplesFor>;
}) {
  const gradient = useId();
  const [key, label, Icon] = metric;
  const first = samples[0];
  const last = samples.at(-1);
  const change = last && first ? last.value - first.value : 0n;
  const caption = <figcaption>
    <span><Icon />{label}</span>
    {change !== 0n && <strong title="区间净变化" className={change > 0n ? "increase" : "decrease"}>{changeText(change)}</strong>}
  </figcaption>;
  if (!last || samples.length < 2) {
    return <figure data-metric={key}>{caption}<p>{last ? "采样不足" : "暂无采样"}</p></figure>;
  }

  const low = samples.reduce((min, { value }) => value < min ? value : min, first.value);
  const high = samples.reduce((max, { value }) => value > max ? value : max, first.value);
  const step = 290 / (points.length - 1);
  const plot = samples.map(sample => ({
    ...sample,
    x: 5 + step * sample.index,
    y: high === low ? (low === 0n ? 70 : 40) : 70 - 62 * Number(sample.value - low) / Number(high - low),
  }));
  return <figure data-metric={key}>
    {caption}
    <svg className="trend-plot" viewBox="0 0 300 80" role="img" aria-label={`${label}每日总数`}>
      <defs>
        <linearGradient id={gradient} x1="0" y1="0" x2="0" y2="80" gradientUnits="userSpaceOnUse">
          <stop stopColor="currentColor" stopOpacity=".18" />
          <stop offset="1" stopColor="currentColor" stopOpacity="0" />
        </linearGradient>
      </defs>
      {plot.map(({ index, x, y }, i) => {
        const prev = plot[i - 1];
        if (!prev) return null;
        return <g key={index}>
          {high !== low && <path d={`M${prev.x} ${prev.y} L${x} ${y} V80 H${prev.x} Z`} fill={`url(#${gradient})`} />}
          <line x1={prev.x} y1={prev.y} x2={x} y2={y} />
        </g>;
      })}
      {plot.map(({ index, x, y, value, sampledAt }, i) => {
        const prev = plot[i - 1];
        const delta = prev && value !== prev.value ? ` · 较上次 ${changeText(value - prev.value)}` : "";
        return <g key={index}>
          <circle cx={x} cy={y} r="3" />
          <rect x={x - step / 2} width={step} height="80" fill="transparent">
            <title>{`${formatDate(sampledAt ?? undefined)}（上海时间） · ${label} ${value.toLocaleString("zh-CN")}${delta}`}</title>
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
    queryKey: ["project-trends", projectId, 90],
    queryFn: ({ signal }) => getTrends(projectId, 90, signal),
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
  const history = query.data?.data.points;
  if (history && !query.isError && !series.some(([key]) => samplesFor(history, key).length >= 2)) return null;

  const points = history?.slice(-days) ?? [];
  const charts = series.map(metric => ({ metric, samples: samplesFor(points, metric[0]) }));
  return <section className="project-trends" aria-labelledby="trends-title">
    <div className="trend-toolbar">
      <h2 id="trends-title">互动趋势</h2>
      {history && <div role="group" aria-label="趋势时间范围">
        {([7, 30, 90] as const).map(range => <button key={range} type="button" aria-pressed={days === range}
          onClick={() => setDays(range)}>近 {range} 天</button>)}
      </div>}
    </div>
    {query.isPending && <p role="status">正在读取趋势…</p>}
    {query.isError && <RequestFailure error={query.error} retry={() => void query.refetch()} />}
    {history && (charts.some(({ samples }) => samples.length >= 2) ? <div className="trend-grid">
      {charts.map(({ metric, samples }) => <TrendChart key={metric[0]} metric={metric} points={points} samples={samples} />)}
    </div> : <p>近 {days} 天采样不足，请选择更长的时间范围。</p>)}
  </section>;
}
