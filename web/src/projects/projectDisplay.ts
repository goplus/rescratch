import { IconBookmark, IconEye, IconHeart, IconRemix } from "../icons";

export const metrics = [
  ["views", "浏览量", IconEye],
  ["loves", "点赞", IconHeart],
  ["favorites", "收藏", IconBookmark],
  ["remixes", "被改编", IconRemix],
] as const;

const options: Intl.DateTimeFormatOptions = { timeZone: "Asia/Shanghai", month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23" };
const year = new Intl.DateTimeFormat("zh-CN", { year: "numeric", timeZone: options.timeZone });
const short = new Intl.DateTimeFormat("zh-CN", options);
const full = new Intl.DateTimeFormat("zh-CN", { ...options, year: "numeric" });

export function formatDate(value?: string) {
  const time = Date.parse(value ?? "");
  if (!Number.isFinite(time)) return "未记录";
  return (year.format(time) === year.format(Date.now()) ? short : full).format(time);
}
