import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { DropdownMenu } from "radix-ui";
import { ChevronDown } from "lucide-react";
import { Button } from "../components/ui/button";
import { ApiError, getVersionAssets, getVersionExport, nativeExtension, type ExportExtension, type ProjectVersion } from "./api";
import { saveVersionExport } from "./saveVersionZip";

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

  const incomplete = !version.complete && !version.onDemand;
  const native = nativeExtension(version.format);

  async function download(extension: ExportExtension) {
    if (!enabled || active.current) return;
    setError("");
    if (extension === "zip" && incomplete && !confirmMissing(version.missingAssetCount)) return;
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
      if (extension !== "zip" && !checked.complete && !checked.onDemand) throw new ApiError(409, "作品缺件", "VERSION_INCOMPLETE");
      if (checked.format !== version.format) throw new Error("版本格式不匹配");
      if (!checked.complete && !checked.onDemand && (version.complete || checked.missingAssetCount !== version.missingAssetCount)
          && !confirmMissing(checked.missingAssetCount)) return;

      const label = extension.toUpperCase();
      setProgress(`正在下载 ${label}…`);
      failure = `${label} 下载失败`;
      let blob: Blob;
      try {
        blob = await getVersionExport(projectId, checked.versionId, extension, !checked.complete && !checked.onDemand, signal, historyId);
      } catch (cause) {
        if (signal.aborted || extension !== "zip" || !checked.onDemand || !(cause instanceof ApiError) || !cause.missingCount) throw cause;
        if (!confirmMissing(cause.missingCount)) return;
        blob = await getVersionExport(projectId, checked.versionId, extension, true, signal, historyId);
      }
      setProgress(`正在校验 ${label}…`);
      failure = `${label} 校验失败`;
      await saveVersionExport(blob, `${projectId}-${checked.versionId.slice(0, 12)}.${extension}`, extension, signal, checked);
    } catch (cause) {
      if (signal.aborted) return;
      if (cause instanceof ApiError && cause.code === "VERSION_INCOMPLETE") {
        failure = cause.missingCount ? `缺少 ${cause.missingCount} 个素材，可选择导出不完整 ZIP。` : "素材状态已变化，请核对缺件后重新导出。";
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
    {incomplete && <small>当前版本缺 {version.missingAssetCount} 件</small>}
    <DropdownMenu.Root>
      <DropdownMenu.Trigger asChild>
        <Button variant="outline" size="sm" title={enabled ? undefined : "导出暂未开放"} type="button" disabled={!enabled || !!progress}>
          {progress || (current ? "导出当前版本" : "导出作品")} <ChevronDown size={14} />
        </Button>
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content className="export-menu" align="end" sideOffset={4}>
          {native && <DropdownMenu.Item disabled={incomplete} onSelect={() => void download(native)}>
            Scratch 作品 (.{native}){incomplete && " · 缺少素材"}
          </DropdownMenu.Item>}
          <DropdownMenu.Item onSelect={() => void download("zip")}>
            {!incomplete ? "导出 ZIP 归档包" : "仍要导出不完整包"}
          </DropdownMenu.Item>
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
    {error && <span role="alert">{error}</span>}
  </div>;
}
