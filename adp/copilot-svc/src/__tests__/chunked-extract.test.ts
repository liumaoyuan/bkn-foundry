import { describe, expect, it, vi, beforeEach } from "vitest";

const extractIrFromChunk = vi.fn();
const extractIrFromChunkPlatform = vi.fn();

vi.mock("../llm.js", () => ({
  extractIrFromChunk,
  extractIrFromChunkPlatform,
}));

const { CHUNK_THRESHOLD, extractTextChunked, shouldChunkText } = await import("../chunked-extract.js");

const longText = Array.from({ length: 60 }, (_, index) => `第${index}段：设备包含部件，部件发生故障。`).join("\n\n");

beforeEach(() => {
  extractIrFromChunk.mockReset();
  extractIrFromChunkPlatform.mockReset();
});

describe("shouldChunkText", () => {
  it("only chunks texts above the threshold", () => {
    expect(shouldChunkText("short text")).toBe(false);
    expect(shouldChunkText("x".repeat(CHUNK_THRESHOLD))).toBe(false);
    expect(shouldChunkText("x".repeat(CHUNK_THRESHOLD + 1))).toBe(true);
  });
});

describe("extractTextChunked", () => {
  it("merges fragments and reports a trace", async () => {
    extractIrFromChunk.mockImplementation(async () => ({
      raw: {
        objectTypes: [
          { id: "equip", name: "设备" },
          { id: "component", name: "部件" },
        ],
        relations: [{ id: "has_part", name: "包含部件", source: "equip", target: "component" }],
      },
    }));

    const result = await extractTextChunked(longText, { maxChars: 200, overlap: 20 });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.trace.chunks).toBeGreaterThan(1);
    expect(result.trace.objects).toBe(2);
    expect(result.trace.failedChunks).toBe(0);
    expect(extractIrFromChunk).toHaveBeenCalled();
  });

  it("returns an error when every chunk fails", async () => {
    extractIrFromChunk.mockResolvedValue({ error: "timeout" });
    const result = await extractTextChunked(longText, { maxChars: 200, overlap: 20 });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error).toContain("分块抽取均失败");
    expect(result.trace?.failedChunks).toBeGreaterThan(0);
  });

  it("tolerates partial failures", async () => {
    let calls = 0;
    extractIrFromChunk.mockImplementation(async () => {
      calls += 1;
      return calls === 1
        ? { error: "boom" }
        : { raw: { objectTypes: [{ id: "equip", name: "设备" }] } };
    });
    const result = await extractTextChunked(longText, { maxChars: 200, overlap: 20 });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.trace.failedChunks).toBe(1);
    expect(result.trace.warnings.some((warning) => warning.includes("抽取失败"))).toBe(true);
  });

  it("fails when chunks produce no objects", async () => {
    extractIrFromChunk.mockResolvedValue({ raw: {} });
    const result = await extractTextChunked(longText, { maxChars: 200, overlap: 20 });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.error).toContain("未得到任何对象");
  });
});
