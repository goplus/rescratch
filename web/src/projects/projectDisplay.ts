import { IconBookmark, IconEye, IconHeart, IconRemix } from "../icons";

export const metrics = [
  ["views", "浏览量", IconEye],
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
  ["remixes", "改编", IconRemix],
] as const;

const dateFormat = new Intl.DateTimeFormat("zh-CN", { dateStyle: "medium", timeStyle: "short", hour12: false });

export function formatDate(value?: string) {
  const timestamp = Date.parse(value ?? "");
  return Number.isFinite(timestamp) ? dateFormat.format(timestamp) : "—";
}
