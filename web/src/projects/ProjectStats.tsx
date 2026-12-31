import { IconBookmark, IconEye, IconHeart, IconRemix } from "../icons";
import type { ProjectListItem } from "./api";

const compactCount = new Intl.NumberFormat("zh-CN", { notation: "compact", maximumFractionDigits: 1 });
const fullCount = new Intl.NumberFormat("en-US");

const counters = [
  ["views", "浏览量", IconEye],
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
  ["remixes", "被改编", IconRemix],
] as const;

export function ProjectStats({ metrics, compact }: { metrics: ProjectListItem["metrics"]; compact?: boolean }) {
  if (!metrics || !counters.some(([key]) => metrics[key] !== undefined)) return null;
  return (
    <dl className={compact ? "gallery-stats" : "batch-stats"} aria-label="互动统计">
      {counters.map(([key, label, Icon]) => {
        const value = metrics[key];
        if (value === undefined) return null;
        const count = BigInt(value);
        const full = fullCount.format(count);
        return (
          <div key={key} title={compact ? `${label} ${full}` : undefined}>
            <dt><Icon /><span className={compact ? "sr-only" : undefined}>{label}</span></dt>
            <dd>{compact ? compactCount.format(count) : full}</dd>
          </div>
        );
      })}
    </dl>
  );
}
