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

function MediaImage({ src }: { src: string }) {
  return <img key={src} src={src} alt="" loading="lazy" decoding="async"
    onError={event => { event.currentTarget.hidden = true; }} />;
}

interface CoverProps {
  projectId: string;
  title?: string;
  src?: string;
  unavailable?: boolean;
}

export function CoverFallback({ projectId, title, src, unavailable }: CoverProps) {
  return (
    <span aria-hidden="true" className="gallery-cover" data-tone={paletteFor(projectId)}
      data-unavailable={unavailable || undefined}>
      <span className="gallery-monogram">{initial(title)}</span>
      {src && <MediaImage src={src} />}
    </span>
  );
}

export function Avatar({ author, src }: { author?: string; src?: string }) {
  const name = author?.trim();
  return (
    <span aria-hidden="true" className="gallery-avatar" data-tone={name ? paletteFor(name) : "neutral"}>
      {initial(name)}
      {src && <MediaImage src={src} />}
    </span>
  );
}
