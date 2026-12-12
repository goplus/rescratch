import { useEffect, useState } from "react";
import { Activity, BookOpen, KeyRound, Layers, Moon, Settings, Sun, Users } from "lucide-react";
import { Sidebar, SidebarContent, SidebarFooter, SidebarGroup, SidebarGroupLabel, SidebarHeader, SidebarMenu, SidebarMenuButton, SidebarMenuItem, SidebarRail } from "./components/ui/sidebar";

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

export function AppSidebar({ onList, onCollectionStatus, onPartners, onRepos }: { onRepos: boolean; onPartners: boolean; onList: boolean; onCollectionStatus: boolean }) {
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
  return <Sidebar collapsible="icon" aria-label="主导航">
    <SidebarHeader>
      <SidebarMenu><SidebarMenuItem>
        <SidebarMenuButton asChild size="lg" tooltip="Scratch Mirror">
          <a href="/" aria-label="Scratch Mirror 作品列表"><span className="mirror-brand">S</span><strong>Scratch Mirror</strong></a>
        </SidebarMenuButton>
      </SidebarMenuItem></SidebarMenu>
    </SidebarHeader>
    <SidebarContent>
      <SidebarGroup>
        <SidebarGroupLabel>归档</SidebarGroupLabel>
        <SidebarMenu>
          <SidebarMenuItem><SidebarMenuButton asChild isActive={!onCollectionStatus && !onPartners && !onRepos} tooltip="作品">
            <a href="/" aria-label="作品" aria-current={onList ? "page" : onCollectionStatus || onPartners || onRepos ? undefined : "location"}><Layers /><span>作品</span></a>
          </SidebarMenuButton></SidebarMenuItem>
          <SidebarMenuItem><SidebarMenuButton asChild isActive={onRepos} tooltip="仓库">
            <a href="/repositories" aria-current={onRepos ? "page" : undefined}><BookOpen /><span>仓库</span></a>
          </SidebarMenuButton></SidebarMenuItem>
          <SidebarMenuItem><SidebarMenuButton disabled aria-label="作者，即将上线"><Users /><span>作者</span></SidebarMenuButton></SidebarMenuItem>
          <SidebarMenuItem><SidebarMenuButton asChild isActive={onCollectionStatus} tooltip="采集状态">
            <a href="/collection-status" aria-current={onCollectionStatus ? "page" : undefined}><Activity /><span>采集状态</span></a>
          </SidebarMenuButton></SidebarMenuItem>
          <SidebarMenuItem><SidebarMenuButton asChild isActive={onPartners} tooltip="开发者中心">
            <a href="/partners" aria-current={onPartners ? "page" : undefined}><KeyRound /><span>开发者中心</span></a>
          </SidebarMenuButton></SidebarMenuItem>
        </SidebarMenu>
      </SidebarGroup>
    </SidebarContent>
    <SidebarFooter>
      <SidebarMenu>
        <SidebarMenuItem><SidebarMenuButton tooltip={toggleLabel} aria-label={toggleLabel}
          onClick={() => selectTheme(theme === "light" ? "dark" : "light")}>
          {theme === "light" ? <Moon /> : <Sun />}<span>{toggleLabel}</span>
        </SidebarMenuButton></SidebarMenuItem>
        <SidebarMenuItem><SidebarMenuButton tooltip="设置" aria-label="设置" popoverTarget="appearance-settings">
          <Settings /><span>设置</span>
        </SidebarMenuButton></SidebarMenuItem>
      </SidebarMenu>
    </SidebarFooter>
    <SidebarRail />
    <div className="appearance-popover" id="appearance-settings" popover="auto" aria-label="外观设置">
      <fieldset><legend>外观</legend>
        {([["system", "跟随系统"], ["light", "浅色"], ["dark", "深色"]] as const).map(([value, label]) =>
          <label key={value}><input type="radio" name="theme" checked={preference === value}
            onChange={() => selectTheme(value)} />{label}</label>)}
      </fieldset>
    </div>
  </Sidebar>;
}
