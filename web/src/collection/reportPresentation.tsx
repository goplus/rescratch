import { type MouseEvent, type ReactNode } from "react";
import { Button } from "../components/ui/button";
import { ApiError } from "../projects/api";

const utc = new Intl.DateTimeFormat("sv-SE", {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "UTC",
});

export function Time({ value }: { value: string }) {
  return <time dateTime={value}>{utc.format(new Date(value))} UTC</time>;
}

export function StatusLink({ href, navigate, children }: {
  href: string;
  navigate: (href: string) => void;
  children: ReactNode;
}) {
  function follow(event: MouseEvent<HTMLAnchorElement>) {
    if (event.defaultPrevented || event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    event.preventDefault();
    navigate(href);
  }
  return <a href={href} onClick={follow}>{children}</a>;
}

export function StatusError({ error, retry }: { error: Error; retry?: () => void }) {
  const status = error instanceof ApiError ? error.status : undefined;
  const action = status === 401 || status === 403 || status === 404 ? undefined : retry;
  return <p className="banner collection-error" role="alert">
    <span>{status === 401 ? "请登录后查看采集状态。" : status === 403 ? "权限不足。"
      : status === 404 ? "采集轮次不存在。" : "状态暂时查不到。"}</span>
    {action && <Button variant="outline" size="sm" onClick={action}>重试</Button>}
  </p>;
}
