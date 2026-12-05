import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { ApiError, getVersionAssets, getVersionExport, type ProjectVersion } from "./api";
import { saveVersionZip } from "./saveVersionZip";

const enabled = import.meta.env.VITE_EXPORT_ENABLED !== "false";

function confirmMissing(count: number) {
  return window.confirm(`当前源码版本不完整，缺 ${count} 件。仍要导出不完整包？`);
}

export function ExportVersion({ projectId, version, historyId, current = false }: { projectId: string; version: ProjectVersion; current?: boolean; historyId?: string }) {
  const client = useQueryClient();
  const active = useRef<AbortController | null>(null);
  const [progress, setProgress] = useState("");
  const [error, setError] = useState("");
  useEffect(() => () => active.current?.abort(), []);

  async function download() {
    if (!enabled || active.current) return;
    setError("");
    if (!version.complete && !confirmMissing(version.missingAssetCount)) return;
    const controller = new AbortController();
    const { signal } = controller;
    active.current = controller;
    const queryKey = ["project-version-assets", projectId, version.versionId, historyId];
    let failure = "未能刷新版本状态";
    try {
      setProgress("正在核对版本…");
      const fresh = await getVersionAssets(projectId, version.versionId, signal, historyId);
      const checked = fresh.data.version;
      if (checked.versionId !== version.versionId) throw new Error("版本不匹配");
      client.setQueryData(queryKey, fresh);
      if (!checked.complete && (version.complete || checked.missingAssetCount !== version.missingAssetCount)
          && !confirmMissing(checked.missingAssetCount)) return;

      setProgress("正在下载 ZIP…");
      failure = "ZIP 下载失败";
      const blob = await getVersionExport(projectId, checked.versionId, !checked.complete, signal, historyId);
      setProgress("正在校验 ZIP…");
      failure = "ZIP 校验失败";
      await saveVersionZip(blob, `${projectId}-${checked.versionId.slice(0, 12)}.zip`, signal);
    } catch (cause) {
      if (signal.aborted) return;
      if (cause instanceof ApiError && cause.code === "VERSION_INCOMPLETE") {
        failure = "素材状态已变化，请核对缺件后重新导出。";
        void client.invalidateQueries({ queryKey });
      } else {
        const status = cause instanceof ApiError ? `（HTTP ${cause.status}）` : "";
        failure = `${failure}${status}，请重试。`;
      }
      if (cause instanceof ApiError && cause.requestId) failure += ` 请求 ID ${cause.requestId}`;
      setError(failure);
    } finally {
      active.current = null;
      if (!signal.aborted) setProgress("");
    }
  }

  return <div className="export-version">
    {!version.complete && <small>当前版本缺 {version.missingAssetCount} 件</small>}
    <Button variant="outline" size="sm" title={enabled ? undefined : "导出暂未开放"} type="button" disabled={!enabled || !!progress} onClick={() => void download()}>
      {progress || (!version.complete ? "仍要导出不完整包" : current ? "导出当前版本" : "导出 ZIP")}
    </Button>
    {error && <span role="alert">{error}</span>}
  </div>;
}
