import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { DropdownMenu } from "radix-ui";
import { ChevronDown } from "lucide-react";
import { Button } from "../components/ui/button";
import { ApiError, getVersionExport, nativeExtension, type ExportExtension, type ProjectVersion } from "./api";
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
    const controller = new AbortController();
    const { signal } = controller;
    active.current = controller;
    const queryKey = ["project-version-assets", projectId, version.versionId, historyId];
    const label = extension.toUpperCase();
    let failure = `${label} 下载失败`;
    try {
      setProgress(`正在下载 ${label}…`);
      let blob: Blob;
      try {
        blob = await getVersionExport(projectId, version.versionId, extension, false, signal, historyId);
      } catch (cause) {
        if (signal.aborted || extension !== "zip" || !(cause instanceof ApiError) || !cause.missingCount) throw cause;
        if (!confirmMissing(cause.missingCount)) return;
        blob = await getVersionExport(projectId, version.versionId, extension, true, signal, historyId);
      }
      setProgress(`正在校验 ${label}…`);
      failure = `${label} 校验失败`;
      await saveVersionExport(blob, `${projectId}-${version.versionId.slice(0, 12)}.${extension}`, extension, signal, version);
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
