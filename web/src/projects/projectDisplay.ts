const options: Intl.DateTimeFormatOptions = { timeZone: "Asia/Shanghai", month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", hourCycle: "h23" };
const year = new Intl.DateTimeFormat("zh-CN", { year: "numeric", timeZone: options.timeZone });
const short = new Intl.DateTimeFormat("zh-CN", options);
const full = new Intl.DateTimeFormat("zh-CN", { ...options, year: "numeric" });

export function formatDate(value?: string) {
  const time = Date.parse(value ?? "");
  if (!Number.isFinite(time)) return "未记录";
  return (year.format(time) === year.format(Date.now()) ? short : full).format(time);
}
