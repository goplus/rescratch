import type { ExportExtension, ProjectVersion } from "./api";

async function verifyZip(blob: Blob, extension: ExportExtension, signal: AbortSignal) {
  const { BlobReader, ZipReader } = await import("@zip.js/zip.js/lib/zip-core-native.js");
  const reader = new ZipReader(new BlobReader(blob), { strictness: "strict", checkCrc32: true, useWebWorkers: false, signal });
  try {
    const entries = await reader.getEntries();
    const files = new Set(entries.filter(entry => !entry.directory).map(entry => entry.filename));
    if (extension === "zip" ? !files.has("source/version.json") : !files.has("project.json") || files.has("source/version.json")) {
      throw new Error("导出文件目录不正确。");
    }
    for (const entry of entries) {
      // Verify each entry's CRC without retaining the decompressed files.
      if (!entry.directory) await entry.getData(new WritableStream());
    }
  } finally {
    await reader.close();
  }
}

export async function saveVersionExport(
  blob: Blob, filename: string, extension: ExportExtension, signal: AbortSignal,
  version: Pick<ProjectVersion, "byteSize" | "versionId">,
) {
  if (extension === "sb") {
    if (String(blob.size) !== version.byteSize) throw new Error("Scratch 1 文件长度与所选版本不一致。");
    if (!/^ScratchV0[12]$/.test(await blob.slice(0, 10).text())) throw new Error("无效的 Scratch 1 文件。");
    signal.throwIfAborted();
    const digest = await crypto.subtle.digest("SHA-256", await blob.arrayBuffer());
    const hash = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
    if (hash !== version.versionId) throw new Error("Scratch 1 文件摘要与所选版本不一致。");
  } else {
    await verifyZip(blob, extension, signal);
  }
  signal.throwIfAborted();
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.append(link);
  try {
    link.click();
  } finally {
    link.remove();
    // Give the browser's download manager time to take ownership of the Blob.
    window.setTimeout(() => URL.revokeObjectURL(url), 60_000);
  }
}
