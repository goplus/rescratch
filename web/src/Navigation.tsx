import { useEffect, useState } from "react";
import { IconProjects, UiIcon } from "./icons";

type Theme = "light" | "dark" | "system";
const preferenceKey = "scratch-mirror-theme";
const systemDark = window.matchMedia("(prefers-color-scheme: dark)");

function savedTheme(): Theme {
  try {
    const saved = localStorage.getItem(preferenceKey);
    if (saved === "light" || saved === "dark") return saved;
  } catch { /* The system preference also works without storage. */ }
  return "system";
}

function applyTheme(preference: Theme) {
  const theme = preference === "system" ? (systemDark.matches ? "dark" : "light") : preference;
  document.documentElement.dataset.theme = theme;
  return theme;
}

const initialPreference = savedTheme();
const initialTheme = applyTheme(initialPreference);

export function IconNav({ onList }: { onList: boolean }) {
  const [preference, setPreference] = useState(initialPreference);
  const [theme, setTheme] = useState(initialTheme);

  useEffect(() => {
    const update = () => setTheme(applyTheme(preference));
    update();
    systemDark.addEventListener("change", update);
    return () => systemDark.removeEventListener("change", update);
  }, [preference]);

  function selectTheme(value: Theme) {
    setPreference(value);
    try { localStorage.setItem(preferenceKey, value); } catch { /* Keep the session choice. */ }
  }

  const toggleLabel = theme === "light" ? "切换到深色模式" : "切换到浅色模式";
  return <nav className="icon-rail" aria-label="主导航">
    <a className="rail-button rail-brand" href="/" aria-label="Scratch Mirror 作品列表" data-tip="Scratch Mirror">
      <span>S</span>
    </a>
    <div className="rail-group rail-sections">
      <a className="rail-button rail-selected" href="/" aria-label="作品" data-tip="作品"
        aria-current={onList ? "page" : "location"}><IconProjects /></a>
      <button className="rail-button" type="button" aria-label="作者，即将上线" aria-disabled="true" data-tip="即将上线">
        <UiIcon name="users" />
      </button>
      <button className="rail-button" type="button" aria-label="采集状态，即将上线" aria-disabled="true" data-tip="即将上线">
        <UiIcon name="activity" />
      </button>
    </div>
    <div className="rail-group rail-options">
      <button className="rail-button" type="button" aria-label={toggleLabel} data-tip={toggleLabel}
        onClick={() => selectTheme(theme === "light" ? "dark" : "light")}>
        <UiIcon name={theme === "light" ? "moon" : "sun"} />
      </button>
      <button className="rail-button" type="button" aria-label="设置" data-tip="设置" popoverTarget="appearance-settings">
        <UiIcon name="settings" />
      </button>
    </div>
    <div className="appearance-popover" id="appearance-settings" popover="auto" aria-label="外观设置">
      <fieldset><legend>外观</legend>
        {([["system", "跟随系统"], ["light", "浅色"], ["dark", "深色"]] as const).map(([value, label]) =>
          <label key={value}><input type="radio" name="theme" checked={preference === value}
            onChange={() => selectTheme(value)} />{label}</label>)}
      </fieldset>
    </div>
  </nav>;
}
