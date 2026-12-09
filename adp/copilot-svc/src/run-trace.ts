/**
 * Extraction run trace (M3b, §B.7).
 *
 * Every analysis of a non-trivial document stores a small, reviewable record:
 * which inputs went in (masked, hashed), how they were chunked, which model and
 * prompt version produced the draft, the validator outcome and the chunk-level
 * quality metrics. The record is what the frontend “质量” tab lists and what
 * `GET /runs/:runId/manifest` downloads as `manifest.json`.
 *
 * Storage: `<cwd>/data/runs/<runId>.json` (override with `COPILOT_RUNS_DIR`).
 * Kept deliberately simple — a bounded JSON directory, no database.
 */
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { resolve } from "node:path";

/** How many traces are kept on disk; older runs are pruned after each write. */
export const RUN_RETENTION = 20;

/** Bumped when the extraction prompt/stage layout changes materially. */
export const PROMPT_VERSION = "pipeline-m2.2";

const RUN_ID_PATTERN = /^run_\d{8}_\d{6}(_[a-z0-9]{4})?$/;

export type RunTraceInput = {
  kind: "schema" | "document" | "text";
  name: string;
  chars: number;
  sha256: string;
};

export type RunTraceModel = {
  provider: "platform" | "openai-compatible";
  name: string;
};

export type RunTraceChunkDetail = {
  index: number;
  start: number;
  end: number;
  chars: number;
  ok: boolean;
  candidates: number;
  durationMs: number;
};

export type RunTraceChunking = {
  chunks: number;
  totalChars: number;
  coveredChars: number;
  truncatedChars: number;
  failedChunks: number;
  candidates: number;
  mergedObjects: number;
  selfRelationsDropped: number;
  /** Aggregated quality indicators (§B.4 / §B.5), all 0..1 unless noted. */
  quality?: Record<string, number>;
  truncated: boolean;
  details: RunTraceChunkDetail[];
};

export type RunTraceValidator = {
  code: string;
  level: "error" | "warning" | "info";
  count: number;
  fixed: number;
};

export type RunTrace = {
  runId: string;
  startedAt: string;
  finishedAt: string;
  mode: "llm" | "heuristic";
  model: RunTraceModel;
  promptVersion: string;
  inputs: RunTraceInput[];
  chunking?: RunTraceChunking;
  validators: RunTraceValidator[];
  summary: { objects: number; relations: number };
};

export type RunTraceSummary = Pick<
  RunTrace,
  "runId" | "startedAt" | "finishedAt" | "mode" | "model"
> & {
  chunks: number;
  objects: number;
  relations: number;
  failedChunks: number;
};

export function sha256Text(text: string): string {
  return createHash("sha256").update(text, "utf8").digest("hex");
}

/** `run_YYYYMMDD_HHMMSS`; a short suffix is added when two runs collide. */
export function createRunId(now: Date = new Date()): string {
  const pad = (value: number) => String(value).padStart(2, "0");
  return [
    "run",
    `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}`,
    `${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`,
  ].join("_");
}

export function resolveRunsDir(): string {
  return process.env.COPILOT_RUNS_DIR
    ? resolve(process.env.COPILOT_RUNS_DIR)
    : resolve(process.cwd(), "data", "runs");
}

export function isRunId(runId: string): boolean {
  return RUN_ID_PATTERN.test(runId);
}

function collectValidatorStats(
  issues: Array<{ code?: string; level?: string; fixed?: boolean }>,
): RunTraceValidator[] {
  const byKey = new Map<string, RunTraceValidator>();
  for (const issue of issues) {
    const code = issue.code || "unknown";
    const level = (issue.level === "error" || issue.level === "warning" ? issue.level : "info") as
      | "error"
      | "warning"
      | "info";
    const key = `${level}:${code}`;
    const current = byKey.get(key) ?? { code, level, count: 0, fixed: 0 };
    current.count += 1;
    if (issue.fixed) current.fixed += 1;
    byKey.set(key, current);
  }
  return [...byKey.values()].sort((left, right) => right.count - left.count);
}

export type RunTraceContext = {
  mode: "llm" | "heuristic";
  model: RunTraceModel;
  startedAt: Date;
  inputs: RunTraceInput[];
  chunking?: {
    chunks: number;
    totalChars: number;
    coveredChars: number;
    truncatedChars: number;
    failedChunks: number;
    candidates?: number;
    mergedObjects?: number;
    selfRelationsDropped?: number;
    details?: RunTraceChunkDetail[];
  };
  quality?: Record<string, number>;
  issues: Array<{ code?: string; level?: string; fixed?: boolean }>;
  summary: { objects: number; relations: number };
};

/** Build the trace record (pure; does not touch the disk). */
export function buildRunTrace(context: RunTraceContext, now: Date = new Date()): RunTrace {
  const chunking = context.chunking
    ? {
        chunks: context.chunking.chunks,
        totalChars: context.chunking.totalChars,
        coveredChars: context.chunking.coveredChars,
        truncatedChars: context.chunking.truncatedChars,
        failedChunks: context.chunking.failedChunks,
        candidates: context.chunking.candidates ?? 0,
        mergedObjects: context.chunking.mergedObjects ?? 0,
        selfRelationsDropped: context.chunking.selfRelationsDropped ?? 0,
        quality: context.quality,
        truncated: context.chunking.truncatedChars > 0,
        details: context.chunking.details ?? [],
      }
    : undefined;

  return {
    runId: createRunId(context.startedAt),
    startedAt: context.startedAt.toISOString(),
    finishedAt: now.toISOString(),
    mode: context.mode,
    model: context.model,
    promptVersion: PROMPT_VERSION,
    inputs: context.inputs,
    chunking,
    validators: collectValidatorStats(context.issues),
    summary: context.summary,
  };
}

function listTraceFiles(dir: string): string[] {
  if (!existsSync(dir)) return [];
  return readdirSync(dir)
    .filter((name) => name.endsWith(".json") && isRunId(name.slice(0, -".json".length)))
    .map((name) => resolve(dir, name))
    .sort((left, right) => {
      try {
        return statSync(right).mtimeMs - statSync(left).mtimeMs;
      } catch {
        return 0;
      }
    });
}

/** Persist one trace atomically and prune the oldest beyond {@link RUN_RETENTION}. */
export function saveRunTrace(trace: RunTrace, dir: string = resolveRunsDir()): RunTrace {
  mkdirSync(dir, { recursive: true });
  let runId = trace.runId;
  let target = resolve(dir, `${runId}.json`);
  if (existsSync(target)) {
    runId = `${runId}_${Math.random().toString(36).slice(2, 6)}`;
    target = resolve(dir, `${runId}.json`);
  }
  const record = { ...trace, runId };
  const tempPath = `${target}.tmp`;
  writeFileSync(tempPath, JSON.stringify(record, null, 2), "utf8");
  renameSync(tempPath, target);

  const files = listTraceFiles(dir);
  for (const stale of files.slice(RUN_RETENTION)) {
    try {
      unlinkSync(stale);
    } catch {
      // A concurrent run may have already pruned it.
    }
  }
  return record;
}

export function readRunTrace(runId: string, dir: string = resolveRunsDir()): RunTrace | null {
  if (!isRunId(runId)) return null;
  const target = resolve(dir, `${runId}.json`);
  if (!existsSync(target)) return null;
  try {
    return JSON.parse(readFileSync(target, "utf8")) as RunTrace;
  } catch {
    return null;
  }
}

function toSummary(trace: RunTrace): RunTraceSummary {
  return {
    runId: trace.runId,
    startedAt: trace.startedAt,
    finishedAt: trace.finishedAt,
    mode: trace.mode,
    model: trace.model,
    chunks: trace.chunking?.chunks ?? 0,
    objects: trace.summary.objects,
    relations: trace.summary.relations,
    failedChunks: trace.chunking?.failedChunks ?? 0,
  };
}

/** Newest first; returns [] when the directory is missing or unreadable. */
export function listRunTraces(
  options: { limit?: number; dir?: string } = {},
): RunTraceSummary[] {
  const dir = options.dir ?? resolveRunsDir();
  const limit = Math.max(1, Math.min(options.limit ?? RUN_RETENTION, 100));
  const summaries: RunTraceSummary[] = [];
  for (const file of listTraceFiles(dir)) {
    if (summaries.length >= limit) break;
    try {
      summaries.push(toSummary(JSON.parse(readFileSync(file, "utf8")) as RunTrace));
    } catch {
      // Skip corrupted records rather than failing the whole list.
    }
  }
  return summaries;
}

/**
 * manifest.json handed to the frontend (§B.7): the run plus enough context to
 * re-derive the draft, without any raw document text.
 */
export function toManifest(trace: RunTrace): Record<string, unknown> {
  return {
    format: "bkn-manifest@1",
    runId: trace.runId,
    startedAt: trace.startedAt,
    finishedAt: trace.finishedAt,
    mode: trace.mode,
    model: trace.model,
    promptVersion: trace.promptVersion,
    inputs: trace.inputs,
    chunks: trace.chunking?.details ?? [],
    chunking: trace.chunking
      ? {
          chunks: trace.chunking.chunks,
          totalChars: trace.chunking.totalChars,
          coveredChars: trace.chunking.coveredChars,
          truncatedChars: trace.chunking.truncatedChars,
          failedChunks: trace.chunking.failedChunks,
          candidates: trace.chunking.candidates,
          mergedObjects: trace.chunking.mergedObjects,
          selfRelationsDropped: trace.chunking.selfRelationsDropped,
          truncated: trace.chunking.truncated,
        }
      : undefined,
    quality: trace.chunking?.quality,
    validators: trace.validators,
    summary: trace.summary,
  };
}
