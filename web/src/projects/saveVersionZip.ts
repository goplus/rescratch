export async function saveVersionZip(blob: Blob, filename: string, signal: AbortSignal) {
  const { BlobReader, ZipReader } = await import("@zip.js/zip.js/lib/zip-core-native.js");
  const reader = new ZipReader(new BlobReader(blob), { strictness: "strict", checkCrc32: true, useWebWorkers: false, signal });
  try {
    const entries = await reader.getEntries();
    if (!entries.some(entry => !entry.directory && entry.filename === "source/version.json")) {
      throw new Error("归档缺少版本清单。");
    }
    for (const entry of entries) {
      // Verify each entry's CRC without retaining the decompressed files.
      if (!entry.directory) await entry.getData(new WritableStream());
    }
  } finally {
    await reader.close();
  }
  signal.throwIfAborted();
  downloadBlob(blob, filename);
}

export function downloadBlob(blob: Blob, filename: string) {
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
