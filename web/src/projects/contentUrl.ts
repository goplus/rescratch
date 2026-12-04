export function contentUrl(path?: string) {
  const origin = import.meta.env.VITE_CONTENT_ORIGIN;
  if (!origin || !path?.startsWith("/api/v1/projects/")) return undefined;
  try {
    const url = new URL(path, origin);
    if (url.origin !== location.origin && ["https:", "http:"].includes(url.protocol)) return url.href;
  } catch { /* Keep the metadata view usable when the content origin is invalid. */ }
  return undefined;
}
