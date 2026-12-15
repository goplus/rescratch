import { useState } from "react";

const palettes = ["sage", "rose", "lilac", "oat", "sky", "mint", "peach"] as const;

function paletteFor(value: string) {
  let hash = 0;
  for (const character of value) {
    hash = (Math.imul(hash, 31) + character.codePointAt(0)!) >>> 0;
  }
  return palettes[hash % palettes.length];
}

function initial(value?: string) {
  return Array.from(value?.trim() ?? "")[0]?.toLocaleUpperCase() || "?";
}

interface CoverProps {
  projectId: string;
  title?: string;
  unavailable?: boolean;
}

export function CoverFallback({ projectId, title, unavailable }: CoverProps) {
  return (
    <span aria-hidden="true" className="gallery-cover" data-tone={paletteFor(projectId)}
      data-unavailable={unavailable || undefined}>
      <span className="gallery-monogram">{initial(title)}</span>
    </span>
  );
}

export function Avatar({ author, path }: { author?: string; path?: string }) {
  const [failedPath, setFailedPath] = useState<string>();
  const name = author?.trim();
  return (
    <span aria-hidden="true" className="gallery-avatar" data-tone={name ? paletteFor(name) : "neutral"}>
      {path && /^\/api\/v1\/users\/[1-9]\d*\/avatar$/.test(path) && failedPath !== path
        ? <img src={path} alt="" loading="lazy" onError={() => setFailedPath(path)} />
        : initial(name)}
    </span>
  );
}
export function AuthorIdentity({ username, userId, avatarPath }: {
  username?: string; userId?: string; avatarPath?: string;
}) {
  const name = username?.trim();
  const label = name ? `@${name}` : userId ? `用户 #${userId}` : "作者未记录";
  const identity = <><Avatar author={name} path={avatarPath} /><span>{label}</span></>;
  return userId
    ? <a className="author-identity" href={`/users/${userId}`}>{identity}</a>
    : <span className="author-identity">{identity}</span>;
}
