import * as Select from "@radix-ui/react-select";
import { UiIcon } from "../icons";

export function ListSelect<V extends string>({ label, options, value, onChange }: {
  label: string;
  options: Record<V, string>;
  value: V;
  onChange: (value: V) => void;
}) {
  const entries = Object.entries<string>(options);
  return <Select.Root value={value || "all"} onValueChange={next => {
    const selected = entries.find(([key]) => (key || "all") === next);
    if (selected) onChange(selected[0] as V);
  }}>
    <Select.Trigger className="list-select-trigger" aria-label={label + "，" + options[value]}>
      {label === "排序" && <UiIcon name="sort" />}
      <span>{value ? options[value] : label}</span>
      <UiIcon name="chevron" />
    </Select.Trigger>
    <Select.Portal>
      <Select.Content className="list-select-menu" position="popper" align="start" sideOffset={4} collisionPadding={8}>
        <Select.Viewport>
          {entries.map(([key, text]) => <Select.Item className="list-select-item" key={key} value={key || "all"}>
            <Select.ItemText>{text}</Select.ItemText>
            <Select.ItemIndicator aria-hidden="true">✓</Select.ItemIndicator>
          </Select.Item>)}
        </Select.Viewport>
      </Select.Content>
    </Select.Portal>
  </Select.Root>;
}
