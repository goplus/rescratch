import { Button } from "../components/ui/button";
import { useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { getVersionAssets, type ProjectVersion } from "./api";

export function ExportVersion({ projectId, version, current = false }: { projectId: string; version: ProjectVersion; current?: boolean }) {
  const enabled = import.meta.env.VITE_EXPORT_ENABLED === "true";
  const client = useQueryClient();
  const lock = useRef(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  function confirmMissing(count: number) {
    return window.confirm(`当前源码版本不完整，缺 ${count} 件。仍要导出不完整包？`);
  }
  async function download() {
    if (!enabled || lock.current) return;
    if (!version.complete && !confirmMissing(version.missingAssetCount)) return;
    lock.current = true;
    setBusy(true);
    setError("");
    try {
      const fresh = await getVersionAssets(projectId, version.versionId);
      client.setQueryData(["project-version-assets", projectId, version.versionId], fresh);
      const checked = fresh.data.version;
      if (!checked.complete && (version.complete || checked.missingAssetCount !== version.missingAssetCount)
          && !confirmMissing(checked.missingAssetCount)) return;
      const link = document.createElement("a");
      link.href = `/api/v1/projects/${projectId}/versions/${checked.versionId}/export${checked.complete ? "" : "?allowIncomplete=true"}`;
      link.download = `${projectId}-${checked.versionId.slice(0, 12)}.zip`;
      document.body.append(link);
      link.click();
      link.remove();
    } catch {
      setError("未能刷新版本状态，请重试。");
    } finally {
      setBusy(false);
      lock.current = false;
    }
  }
  return <div className="export-version">
    {!version.complete && <small>当前版本缺 {version.missingAssetCount} 件</small>}
    <Button variant="outline" size="sm" title={enabled ? undefined : "导出暂未开放"} type="button" disabled={!enabled || busy} onClick={() => void download()}>
      {busy ? "正在核对版本…" : !version.complete ? "仍要导出不完整包" : current ? "导出当前版本" : "导出 ZIP"}
    </Button>
    {error && <span role="alert">{error}</span>}
  </div>;
}
