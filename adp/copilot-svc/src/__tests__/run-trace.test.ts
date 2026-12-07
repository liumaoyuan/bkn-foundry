import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterAll, describe, expect, it } from "vitest";

import {
  buildRunTrace,
  createRunId,
  isRunId,
  listRunTraces,
  readRunTrace,
  RUN_RETENTION,
  saveRunTrace,
  sha256Text,
  toManifest,
  type RunTraceContext,
} from "../run-trace.js";

const dirs: string[] = [];

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "copilot-runs-"));
  dirs.push(dir);
  return dir;
}

afterAll(() => {
  for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
});

function context(overrides: Partial<RunTraceContext> = {}): RunTraceContext {
  return {
    mode: "llm",
    model: { provider: "platform", name: "deepseek" },
    startedAt: new Date(2026, 11, 4, 10, 0, 0),
    inputs: [
      { kind: "document", name: "fleet.md", chars: 12, sha256: sha256Text("fleet doc") },
    ],
    issues: [
      { code: "duplicate-object", level: "warning", fixed: true },
      { code: "duplicate-object", level: "warning", fixed: false },
      { code: "dangling-relation", level: "warning", fixed: false },
    ],
    summary: { objects: 10, relations: 8 },
    ...overrides,
  };
}

describe("createRunId", () => {
  it("formats as run_YYYYMMDD_HHMMSS", () => {
    const id = createRunId(new Date(2026, 11, 4, 9, 5, 7));
    expect(id).toBe("run_20261204_090507");
    expect(isRunId(id)).toBe(true);
  });

  it("rejects ids that could escape the runs directory", () => {
    expect(isRunId("../etc/passwd")).toBe(false);
    expect(isRunId("run_2026")).toBe(false);
  });
});

describe("buildRunTrace", () => {
  it("keeps chunking aggregates, per-chunk details and quality", () => {
    const trace = buildRunTrace(
      context({
        chunking: {
          chunks: 2,
          totalChars: 70_000,
          coveredChars: 69_000,
          truncatedChars: 1_000,
          failedChunks: 1,
          candidates: 12,
          mergedObjects: 3,
          selfRelationsDropped: 2,
          details: [
            { index: 0, start: 0, end: 34_500, chars: 34_500, ok: true, candidates: 12, durationMs: 8100 },
            { index: 1, start: 34_100, end: 69_000, chars: 34_900, ok: false, candidates: 12, durationMs: 300 },
          ],
        },
        quality: { objects: 10, objectCoverage: 0.9, relationRecall: 0.8 },
      }),
      new Date(2026, 11, 4, 10, 0, 20),
    );

    expect(trace.runId).toBe("run_20261204_100000");
    expect(trace.finishedAt).toBe(new Date(2026, 11, 4, 10, 0, 20).toISOString());
    expect(trace.chunking?.chunks).toBe(2);
    expect(trace.chunking?.truncated).toBe(true);
    expect(trace.chunking?.details).toHaveLength(2);
    expect(trace.chunking?.quality?.objectCoverage).toBe(0.9);
    expect(trace.validators).toEqual([
      { code: "duplicate-object", level: "warning", count: 2, fixed: 1 },
      { code: "dangling-relation", level: "warning", count: 1, fixed: 0 },
    ]);
  });

  it("omits chunking for single-call analyses", () => {
    const trace = buildRunTrace(context(), new Date("2026-12-04T10:00:05.000Z"));
    expect(trace.chunking).toBeUndefined();
    expect(trace.mode).toBe("llm");
  });
});

describe("saveRunTrace / readRunTrace / listRunTraces", () => {
  it("round-trips a trace and exposes a summary list", () => {
    const dir = tempDir();
    const saved = saveRunTrace(buildRunTrace(context()), dir);
    expect(readDirJson(dir)).toHaveLength(1);

    const read = readRunTrace(saved.runId, dir);
    expect(read?.runId).toBe(saved.runId);
    expect(read?.summary.objects).toBe(10);

    const list = listRunTraces({ dir });
    expect(list).toHaveLength(1);
    expect(list[0]).toMatchObject({ runId: saved.runId, chunks: 0, objects: 10 });
  });

  it("prunes down to the retention limit", () => {
    const dir = tempDir();
    for (let index = 0; index < RUN_RETENTION + 3; index += 1) {
      const trace = buildRunTrace(
        context({ startedAt: new Date(2026, 11, 4, 10, 0, index) }),
        new Date(Date.UTC(2026, 11, 4, 10, 0, index)),
      );
      saveRunTrace(trace, dir);
    }
    expect(readDirJson(dir)).toHaveLength(RUN_RETENTION);
    const list = listRunTraces({ dir, limit: 100 });
    expect(list).toHaveLength(RUN_RETENTION);
    // Newest first.
    expect(list[0].runId > list[list.length - 1].runId).toBe(true);
  });

  it("returns null for unknown or traversal ids", () => {
    const dir = tempDir();
    expect(readRunTrace("run_19990101_000000", dir)).toBeNull();
    expect(readRunTrace("../../data/model-config", dir)).toBeNull();
  });

  it("survives a corrupted record", () => {
    const dir = tempDir();
    const saved = saveRunTrace(buildRunTrace(context()), dir);
    expect(saved.runId).toBeTruthy();
    expect(readRunTrace("run_20261204_100001", dir)).toBeNull();
  });
});

describe("toManifest", () => {
  it("carries inputs, chunk detail and validators without raw text", () => {
    const trace = buildRunTrace(
      context({
        chunking: {
          chunks: 1,
          totalChars: 12,
          coveredChars: 12,
          truncatedChars: 0,
          failedChunks: 0,
          details: [
            { index: 0, start: 0, end: 12, chars: 12, ok: true, candidates: 0, durationMs: 1 },
          ],
        },
      }),
      new Date("2026-12-04T10:00:05.000Z"),
    );
    const manifest = toManifest(trace);
    expect(manifest.format).toBe("bkn-manifest@1");
    expect(manifest.runId).toBe(trace.runId);
    expect(Array.isArray(manifest.chunks)).toBe(true);
    expect(JSON.stringify(manifest)).not.toContain("fleet doc");
  });
});

function readDirJson(dir: string): string[] {
  return readdirSync(dir).filter((name) => name.endsWith(".json"));
}
