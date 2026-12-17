import { afterEach, expect, it, vi } from "vitest";
import { saveVersionExport } from "./saveVersionZip";

afterEach(() => vi.unstubAllGlobals());

it("downloads only the complete Scratch 1 original for the selected version", async () => {
  const click = vi.fn();
  vi.stubGlobal("document", { createElement: () => ({ click, remove: vi.fn() }), body: { append: vi.fn() } });
  vi.stubGlobal("window", { setTimeout: vi.fn() });
  const original = new Blob(["ScratchV02abc"]);
  const digest = await crypto.subtle.digest("SHA-256", await original.arrayBuffer());
  const versionId = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
  const save = (blob: Blob) => saveVersionExport(blob, "test.sb", "sb", new AbortController().signal, {
    versionId, byteSize: String(original.size),
  });
  await expect(save(original.slice(0, 10))).rejects.toThrow("长度");
  await expect(save(new Blob(["ScratchV02xyz"]))).rejects.toThrow("摘要");
  expect(click).not.toHaveBeenCalled();
  await save(original);
  expect(click).toHaveBeenCalledOnce();
});
