type IconProps = { className?: string };

const paths = {
  users: <><circle cx="9" cy="8" r="3.3" /><path d="M2.5 20v-2a6.5 6.5 0 0 1 13 0v2m1-15a3.4 3.4 0 0 1 0 6.6m2 2a6.4 6.4 0 0 1 3 5.4" /></>,
  activity: <><path d="M3 12h4l3-7 4 14 3-7h4" /></>,
  moon: <path d="M20.8 14.3A9.1 9.1 0 0 1 9.7 3.2a9 9 0 1 0 11.1 11.1Z" />,
  sun: <><circle cx="12" cy="12" r="4" /><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5" /></>,
  settings: <><path d="m10 3-.6 2.3-1.8 1-2.3-.6-2 3.4L5 10.8v2.4l-1.7 1.7 2 3.4 2.3-.6 1.8 1 .6 2.3h4l.6-2.3 1.8-1 2.3.6 2-3.4-1.7-1.7v-2.4l1.7-1.7-2-3.4-2.3.6-1.8-1L14 3Z" /><circle cx="12" cy="12" r="3" /></>,
  grid: <><rect x="3" y="3" width="7" height="7" rx="1" /><rect x="14" y="3" width="7" height="7" rx="1" /><rect x="3" y="14" width="7" height="7" rx="1" /><rect x="14" y="14" width="7" height="7" rx="1" /></>,
  table: <><rect x="3" y="4" width="18" height="16" rx="2" /><path d="M3 9h18M3 14.5h18M9 9v11" /></>,
  sort: <path d="M8 20V4m-4 4 4-4 4 4m4-4v16m-4-4 4 4 4-4" />,
  chevron: <path d="m6 9 6 6 6-6" />,
  filter: <><path d="M3 7h6m4 0h8M3 17h10m4 0h4" /><circle cx="11" cy="7" r="2" /><circle cx="15" cy="17" r="2" /></>,
  reset: <><path d="M3.5 6v5h5M4 10.5A8 8 0 1 1 6 18" /></>,
  close: <path d="m6 6 12 12M18 6 6 18" />,
};

export function UiIcon({ name, className }: IconProps & { name: keyof typeof paths }) {
  return <svg aria-hidden="true" className={className} viewBox="0 0 24 24" fill="none" stroke="currentColor"
    strokeWidth="1.65" strokeLinecap="round" strokeLinejoin="round">{paths[name]}</svg>;
}

export function IconEye({ className }: IconProps) {
  return (
    <svg className={className} width="16" height="16" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M1.5 8s2.3-4 6.5-4 6.5 4 6.5 4-2.3 4-6.5 4-6.5-4-6.5-4Z" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
      <circle cx="8" cy="8" r="1.7" stroke="currentColor" strokeWidth="1.3" />
    </svg>
  );
}

export function IconHeart({ className }: IconProps) {
  return (
    <svg className={className} width="16" height="16" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M8 13.2 2.7 8a3 3 0 0 1 4.2-4.2L8 4.9l1.1-1.1A3 3 0 0 1 13.3 8L8 13.2Z" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
    </svg>
  );
}

export function IconBookmark({ className }: IconProps) {
  return (
    <svg className={className} width="16" height="16" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M4 3h8v10l-4-2.5L4 13V3Z" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
    </svg>
  );
}

export function IconRemix({ className }: IconProps) {
  return (
    <svg className={className} width="16" height="16" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M4 5.4v5.2M12 5.4v.5A2.1 2.1 0 0 1 9.9 8H4" stroke="currentColor" strokeWidth="1.3" strokeLinecap="round" />
      <circle cx="4" cy="4" r="1.4" stroke="currentColor" strokeWidth="1.3" />
      <circle cx="12" cy="4" r="1.4" stroke="currentColor" strokeWidth="1.3" />
      <circle cx="4" cy="12" r="1.4" stroke="currentColor" strokeWidth="1.3" />
    </svg>
  );
}

export function IconProjects({ className }: IconProps) {
  return (
    <svg className={className} width="16" height="16" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <path d="M2.5 6.2 8 3.6l5.5 2.6L8 8.8 2.5 6.2Z" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
      <path d="M2.5 9.1 8 11.7l5.5-2.6" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
      <path d="M2.5 12 8 14.4 13.5 12" stroke="currentColor" strokeWidth="1.3" strokeLinejoin="round" />
    </svg>
  );
}

export function IconSearch({ className }: IconProps) {
  return (
    <svg className={className} width="15" height="15" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <circle cx="7" cy="7" r="4.2" stroke="currentColor" strokeWidth="1.4" />
      <path d="M10.3 10.3 13.2 13.2" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" />
    </svg>
  );
}
