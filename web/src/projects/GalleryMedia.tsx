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

export function Avatar({ author }: { author?: string }) {
  const name = author?.trim();
  return (
    <span aria-hidden="true" className="gallery-avatar" data-tone={name ? paletteFor(name) : "neutral"}>
      {initial(name)}
    </span>
  );
}
