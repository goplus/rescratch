import { IconBookmark, IconHeart } from "../icons";
import type { ProjectListItem } from "./api";

const counters = [
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
] as const;

export function ProjectStats({ metrics, compact }: { metrics: ProjectListItem["metrics"]; compact?: boolean }) {
  if (metrics?.loves === undefined && metrics?.favorites === undefined) return null;
  return (
    <dl className={compact ? "gallery-stats" : "batch-stats"} aria-label="互动统计">
      {counters.map(([key, label, Icon]) => {
        const value = metrics[key];
        return value !== undefined && (
          <div key={key}>
            <dt><Icon /><span className={compact ? "sr-only" : undefined}>{label}</span></dt>
            <dd>{BigInt(value).toLocaleString("en-US")}</dd>
          </div>
        );
      })}
    </dl>
  );
}
