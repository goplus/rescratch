import { contentUrl } from "./contentUrl";
import { useState, type ReactNode } from "react";

export function ArchiveImage({ path, fallback, className }: { path?: string; fallback?: ReactNode; className: string }) {
  const [failed, setFailed] = useState<string>();
  const url = contentUrl(path);
  if (url && failed !== url) {
    return <img alt="" className={className} src={url} loading="lazy" crossOrigin="anonymous"
      referrerPolicy="no-referrer" onError={() => setFailed(url)} />;
  }
  return fallback ?? null;
}
