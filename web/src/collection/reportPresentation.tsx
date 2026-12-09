import { type ComponentProps, type MouseEvent } from "react";
import { Button } from "../components/ui/button";
import { ApiError } from "../projects/api";

const utc = new Intl.DateTimeFormat("sv-SE", {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "UTC",
});

export function Time({ value }: { value: string }) {
  return <time dateTime={value}>{utc.format(new Date(value))} UTC</time>;
}

const local = new Intl.DateTimeFormat("sv-SE", {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit",
  timeZoneName: "shortOffset",
});

export function LocalTime({ value }: { value: string }) {
  return <time dateTime={value}>{local.format(new Date(value))}</time>;
}

export function StatusLink({ href, navigate, ...props }: Omit<ComponentProps<"a">, "href" | "onClick"> & {
  href: string;
  navigate: (href: string) => void;
}) {
  function follow(event: MouseEvent<HTMLAnchorElement>) {
    if (event.defaultPrevented || event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    event.preventDefault();
    navigate(href);
  }
  return <a {...props} href={href} onClick={follow} />;
}

export function StatusError({ error, retry }: { error: Error; retry?: () => void }) {
  const api = error instanceof ApiError ? error : undefined;
  const status = api?.status;
  const missingRun = status === 404 && api?.code === "COLLECTION_RUN_NOT_FOUND";
  const action = status === 401 || status === 403 || missingRun ? undefined : retry;
  return <p className="banner collection-error" role="alert">
    <span>{status === 401 ? "请登录后查看采集状态。" : status === 403 ? "权限不足。"
      : missingRun ? "采集轮次不存在。" : "采集状态加载失败。"}</span>
    {action && <Button variant="outline" size="sm" onClick={action}>重试</Button>}
  </p>;
}
