export function ProjectThumb({ title, size = 40 }: { title?: string; size?: number }) {
  return (
    <span className="thumb thumb-fallback" aria-hidden="true" style={{ width: size, height: size }}>
      {(title?.trim().charAt(0) || "作").toUpperCase()}
    </span>
  );
}
