/**
 * Chunked text extraction (M2 step 1).
 *
 * Wires the pure chunking helpers to the LLM extractors and exposes a single
 * entry point for the routes. Kept separate from `llm.ts` so the orchestration
 * can be unit tested with an injected extractor.
 */
import { runChunkedExtraction, type Candidate, type ChunkOptions } from "./chunking.js";
import { extractIrFromChunk, extractIrFromChunkPlatform } from "./llm.js";

/** Texts longer than this are extracted chunk by chunk instead of being clipped. */
export const CHUNK_THRESHOLD = 60_000;

export const CHUNK_DEFAULTS: Required<ChunkOptions> & { concurrency: number } = {
  maxChars: 12_000,
  overlap: 400,
  maxChunks: 12,
  concurrency: 2,
};

export type ChunkTrace = {
  chunks: number;
  totalChars: number;
  coveredChars: number;
  truncatedChars: number;
  failedChunks: number;
  objects: number;
  relations: number;
  warnings: string[];
  /** Candidate whitelist size used for every chunk (0 = no whitelist). */
  candidates?: number;
  /** Number of synonym objects merged back into a canonical object. */
  mergedObjects?: number;
  /** Relations dropped because both endpoints merged into one object. */
  selfRelationsDropped?: number;
  /** Per-chunk outcome, in source order (used by the run trace / manifest). */
  chunkDetails?: ChunkTraceDetail[];
};

export type ChunkTraceDetail = {
  index: number;
  start: number;
  end: number;
  chars: number;
  ok: boolean;
  candidates: number;
  durationMs: number;
};

export type ChunkedRawResult = {
  ok: true;
  raw: unknown;
  trace: ChunkTrace;
} | {
  ok: false;
  error: string;
  trace?: ChunkTrace;
};

function toTrace(run: Awaited<ReturnType<typeof runChunkedExtraction>>): ChunkTrace {
  return {
    chunks: run.plan.chunks.length,
    totalChars: run.plan.totalChars,
    coveredChars: run.plan.coveredChars,
    truncatedChars: run.plan.truncatedChars,
    failedChunks: run.failedChunks,
    objects: run.result.stats.objects,
    relations: run.result.stats.relations,
    warnings: run.warnings,
    chunkDetails: run.outcomes.map((outcome) => {
      const chunk = run.plan.chunks.find((item) => item.index === outcome.chunkIndex);
      return {
        index: outcome.chunkIndex,
        start: chunk?.start ?? 0,
        end: chunk?.end ?? 0,
        chars: chunk?.text.length ?? 0,
        ok: outcome.ok,
        candidates: outcome.candidates,
        durationMs: outcome.durationMs,
      };
    }),
  };
}

export function shouldChunkText(text: string): boolean {
  return String(text ?? "").length > CHUNK_THRESHOLD;
}

export type TextChunkingOptions = Partial<Required<ChunkOptions>> & {
  concurrency?: number;
  candidates?: Candidate[];
  maxCandidates?: number;
};

function resolveOptions(options: TextChunkingOptions | undefined) {
  return {
    chunk: {
      maxChars: options?.maxChars ?? CHUNK_DEFAULTS.maxChars,
      overlap: options?.overlap ?? CHUNK_DEFAULTS.overlap,
      maxChunks: options?.maxChunks ?? CHUNK_DEFAULTS.maxChunks,
    },
    concurrency: options?.concurrency ?? CHUNK_DEFAULTS.concurrency,
    candidates: options?.candidates,
    maxCandidates: options?.maxCandidates,
  };
}

/**
 * Chunked extraction with the model configured in the service (manual mode).
 * Returns `ok:false` when every chunk failed or the merged draft is empty so
 * the caller can fall back to the single-call path.
 */
export async function extractTextChunked(
  text: string,
  options?: TextChunkingOptions,
): Promise<ChunkedRawResult> {
  const resolved = resolveOptions(options);
  const run = await runChunkedExtraction({
    text,
    options: resolved.chunk,
    concurrency: resolved.concurrency,
    candidates: resolved.candidates,
    maxCandidates: resolved.maxCandidates,
    extract: async ({ chunk, candidates }) => extractIrFromChunk(chunk.text, candidates),
  });
  const trace = toTrace(run);
  if (run.failed) {
    return { ok: false, error: "所有分块抽取均失败", trace };
  }
  if (!trace.objects) {
    return { ok: false, error: "分块抽取未得到任何对象", trace };
  }
  return { ok: true, raw: run.result.raw, trace };
}

/** Same as {@link extractTextChunked} but routed through the platform model. */
export async function extractTextChunkedPlatform(
  token: string,
  model: string,
  modelId: string | undefined,
  text: string,
  options?: TextChunkingOptions,
): Promise<ChunkedRawResult> {
  const resolved = resolveOptions(options);
  const run = await runChunkedExtraction({
    text,
    options: resolved.chunk,
    concurrency: resolved.concurrency,
    candidates: resolved.candidates,
    maxCandidates: resolved.maxCandidates,
    extract: async ({ chunk, candidates }) =>
      extractIrFromChunkPlatform(token, model, modelId, chunk.text, candidates),
  });
  const trace = toTrace(run);
  if (run.failed) {
    return { ok: false, error: "所有分块抽取均失败", trace };
  }
  if (!trace.objects) {
    return { ok: false, error: "分块抽取未得到任何对象", trace };
  }
  return { ok: true, raw: run.result.raw, trace };
}
