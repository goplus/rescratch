import { useQuery } from "@tanstack/react-query";
import { type MouseEventHandler, useId, useState } from "react";
import { IconBookmark, IconEye, IconHeart } from "../icons";
import { getTrends, type TrendDays, type TrendPoint } from "./api";
import { RequestFailure } from "./presentation";
import { formatDate } from "./projectDisplay";
import "./trends.css";

const series = [
  ["views", "浏览量", IconEye],
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
] as const;

export type TrendMetric = typeof series[number][0];

function changeText(change: bigint) {
  return change > 0n ? `+${change.toLocaleString("zh-CN")}` : `−${(-change).toLocaleString("zh-CN")}`;
}

function TrendChart({ metric, label, points }: { metric: TrendMetric; label: string; points: TrendPoint[] }) {
  const gradient = useId();
  const samples = points.flatMap((point, index) => point[metric] === null ? [] : [
    { index, value: BigInt(point[metric]), sampledAt: point.sampledAt },
  ]);
  if (samples.length < 2) {
    return <p className="trend-empty">{samples.length ? "仅有一天采样，至少需要两天的数据才能绘制趋势。" : "该时段暂无采样。"}
      {points.length < 90 && "可切换至更长的时间范围。"}</p>;
  }

  const first = samples[0].value;
  const change = samples[samples.length - 1].value - first;
  const low = samples.reduce((min, { value }) => value < min ? value : min, first);
  const high = samples.reduce((max, { value }) => value > max ? value : max, first);
  const target = (high - low + 3n) / 4n;
  const unit = 10n ** BigInt(target.toString().length - 1);
  const step = unit * ([1n, 2n, 5n].find(n => n * unit >= target) ?? 10n);
  const bottom = high === low && low >= 2n ? low - 2n : low / step * step;
  const intervals = Math.max(4, Number((high - bottom + step - 1n) / step));
  const ticks = Array.from({ length: intervals + 1 }, (_, i) => bottom + BigInt(intervals - i) * step);
  const plot = samples.map(sample => ({
    ...sample,
    x: 100 * sample.index / (points.length - 1),
    y: 100 - 100 * Number(sample.value - bottom) / (intervals * Number(step)),
  }));
  const line = plot.map(({ x, y }) => `${x},${y}`).join(" ");

  return <figure data-metric={metric}>
    <figcaption>
      <span>{points[0].date} 至 {points[points.length - 1].date}</span>
      {change !== 0n && <span>区间净变化 <strong className={change > 0n ? "increase" : "decrease"}>{changeText(change)}</strong></span>}
    </figcaption>
    <div className="trend-chart">
      <div className="trend-scale">
        {ticks.map(value => <span key={String(value)}>{value.toLocaleString("zh-CN")}</span>)}
      </div>
      <div className="trend-plot" data-dense={points.length > 7} style={{ backgroundSize: `100% ${100 / intervals}%` }}>
        <svg viewBox="0 0 100 100" preserveAspectRatio="none" role="img" aria-label={`${label}每日累计值`}>
          <defs>
            <linearGradient id={gradient} x1="0" y1="0" x2="0" y2="100" gradientUnits="userSpaceOnUse">
              <stop stopColor="currentColor" stopOpacity=".18" />
              <stop offset="1" stopColor="currentColor" stopOpacity="0" />
            </linearGradient>
          </defs>
          {high !== low && <polygon points={`${plot[0].x},100 ${line} ${plot[plot.length - 1].x},100`} fill={`url(#${gradient})`} />}
          <polyline points={line} fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
        </svg>
        {plot.map(({ index, x, y, value, sampledAt }, i) => {
          const prev = plot[i - 1];
          const delta = prev && value !== prev.value ? ` · 较上次 ${changeText(value - prev.value)}` : "";
          const text = `${formatDate(sampledAt ?? undefined)}（上海时间） · ${label} ${value.toLocaleString("zh-CN")}${delta}`;
          return <button key={index} type="button" className="trend-point" aria-label={text}
            style={{ left: x + "%", top: y + "%", width: `min(24px, ${100 / (points.length - 1)}%)` }}
            data-below={y < 40} data-side={x < 40 ? "start" : x > 60 ? "end" : "center"}>
            <span>{text}</span>
          </button>;
        })}
        <div className="trend-axis">
          {Array.from({ length: 7 }, (_, i) => {
            const index = Math.round(i * (points.length - 1) / 6);
            return <span key={index} style={{ left: 100 * index / (points.length - 1) + "%" }}>{points[index].date.slice(5)}</span>;
          })}
        </div>
      </div>
    </div>
  </figure>;
}

export function ProjectTrends({ projectId, metric, onNavigate }: {
  projectId: string;
  metric: TrendMetric;
  onNavigate: MouseEventHandler<HTMLAnchorElement>;
}) {
  const [days, setDays] = useState<TrendDays>(7);
  const query = useQuery({
    queryKey: ["project-trends", projectId, 90],
    queryFn: ({ signal }) => getTrends(projectId, 90, signal),
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
  const history = query.data?.data.points;
  const label = series.find(([key]) => key === metric)?.[1] ?? "";
  return <section className="project-trends" aria-labelledby="trends-title">
    <nav aria-labelledby="trends-title">
      <h2 id="trends-title">互动趋势</h2>
      {series.map(([key, name, Icon]) => <a key={key} href={`/projects/${projectId}/insights/${key}${window.location.search}`}
        onClick={onNavigate} aria-current={key === metric ? "page" : undefined}>
        <Icon />{name}
      </a>)}
    </nav>
    <div className="trend-panel">
      <div className="trend-toolbar">
        <h3>{label}趋势</h3>
        {history && <div role="group" aria-label="趋势时间范围">
          {([7, 30, 90] as const).map(range => <button key={range} type="button" aria-pressed={days === range}
            onClick={() => setDays(range)}>近 {range} 天</button>)}
        </div>}
      </div>
      {query.isPending && <p role="status">正在读取趋势…</p>}
      {query.isError && <RequestFailure error={query.error} retry={() => void query.refetch()} />}
      {history && <TrendChart key={metric + days} metric={metric} label={label} points={history.slice(-days)} />}
    </div>
  </section>;
}
