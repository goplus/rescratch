import { useId, type FormEvent } from "react";
import { IconSearch, UiIcon } from "../icons";
import type { ListState } from "./listModel";
import { statusLabels } from "./presentation";

type Filters = Pick<ListState, "q" | "status" | "source">;
const statuses = { "": "全部", ...statusLabels };
const sources = { "": "全部", complete: "完整", partial: "缺素材", unarchived: "尚未归档" };

type FilterPanelProps = {
  state: Filters;
  statusCounts?: Record<ListState["status"], number>;
  sourceCounts?: Record<ListState["source"], number>;
  change: (filters: Partial<Filters>) => void;
  clear: () => void;
  onClose?: () => void;
};

function FilterGroup<Value extends string>({ title, labels, counts, value, change }: {
  title: string;
  labels: Record<Value, string>;
  counts?: Record<Value, number>;
  value: Value;
  change: (choice: Value) => void;
}) {
  const id = useId();
  return <section className="filter-group" aria-labelledby={id}>
    <h2 id={id}>{title}</h2>
    {Object.entries<string>(labels).map(([choice, label]) =>
      <button key={choice} type="button" aria-pressed={choice === value}
        onClick={() => change(choice as Value)}>
        <span>{label}</span><span className="filter-count">{counts?.[choice as Value] ?? "—"}</span>
      </button>)}
  </section>;
}

export function FilterPanel({ state, statusCounts, sourceCounts, change, clear, onClose }: FilterPanelProps) {
  const searchId = useId();
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const input = event.currentTarget.elements.namedItem("q") as HTMLInputElement;
    change({ q: input.value.trim() });
    onClose?.();
  }
  return <>
    {onClose && <div className="drawer-heading"><h2>筛选</h2>
      <button className="icon-button" type="button" aria-label="关闭筛选" onClick={onClose}><UiIcon name="close" /></button>
    </div>}
    <form className="filter-search" role="search" onSubmit={submit} id={searchId}>
      <IconSearch />
      <input key={state.q} type="search" name="q" defaultValue={state.q}
        placeholder="作品 ID 或标题" aria-label="作品 ID 或标题" />
    </form>
    <div className="filter-groups">
      <FilterGroup title="上游状态" labels={statuses} counts={statusCounts}
        value={state.status} change={status => change({ status })} />
      <FilterGroup title="当前源码" labels={sources} counts={sourceCounts}
        value={state.source} change={source => change({ source })} />
    </div>
    <button className="clear-filters" type="reset" form={searchId}
      onClick={() => { clear(); onClose?.(); }}>
      <UiIcon name="reset" />清除筛选
    </button>
  </>;
}
