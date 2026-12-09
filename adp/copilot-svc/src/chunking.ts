/**
 * Chunked extraction helpers (M2).
 *
 * The ontology extraction flow used to send the whole source text to the model
 * in one call. Long inputs are clipped, so the tail of a document silently
 * disappeared. This module splits the source text into overlapping chunks and
 * merges the per-chunk ontology fragments back into one draft.
 *
 * Everything here is deterministic and side-effect free so it can be unit
 * tested without a model.
 */

export type ChunkOptions = {
  /** Maximum characters per chunk. */
  maxChars?: number;
  /** Characters repeated at the start of the next chunk. */
  overlap?: number;
  /** Hard cap on the number of chunks; the tail is reported as truncated. */
  maxChunks?: number;
};

export type SourceChunk = {
  index: number;
  start: number;
  end: number;
  text: string;
};

export type ChunkPlan = {
  chunks: SourceChunk[];
  totalChars: number;
  coveredChars: number;
  truncatedChars: number;
};

export type CandidateKind = "object" | "relation" | "action" | "risk";

export type Candidate = {
  id: string;
  label: string;
  kind: CandidateKind;
  aliases?: string[];
};

export type CandidateSelection = {
  chunkIndex: number;
  candidates: Candidate[];
  dropped: number;
};

export type OntologyFragment = {
  networkId?: string;
  networkName?: string;
  description?: string;
  objectTypes?: unknown[];
  relations?: unknown[];
  actionTypes?: unknown[];
  riskTypes?: unknown[];
  conceptGroups?: unknown[];
};

export type ChunkResult = {
  chunkIndex: number;
  raw: unknown;
};

export type MergeStats = {
  objects: number;
  relations: number;
  actionTypes: number;
  riskTypes: number;
  duplicateObjects: number;
  duplicateRelations: number;
  duplicateActionTypes: number;
  duplicateRiskTypes: number;
};

export type MergeResult = {
  raw: OntologyFragment;
  stats: MergeStats;
};

const DEFAULT_MAX_CHARS = 12_000;
const DEFAULT_OVERLAP = 400;
const DEFAULT_MAX_CHUNKS = 12;

function clampInt(value: number, fallback: number, min: number, max: number): number {
  if (!Number.isFinite(value)) return fallback;
  return Math.min(max, Math.max(min, Math.trunc(value)));
}

function normalizeOptions(options: ChunkOptions | undefined): Required<ChunkOptions> {
  const maxChars = clampInt(options?.maxChars ?? DEFAULT_MAX_CHARS, DEFAULT_MAX_CHARS, 200, 60_000);
  // Overlap must stay smaller than the chunk size, otherwise the walk never
  // advances and we would loop forever.
  const overlap = clampInt(
    options?.overlap ?? DEFAULT_OVERLAP,
    DEFAULT_OVERLAP,
    0,
    Math.max(0, Math.floor(maxChars / 2)),
  );
  const maxChunks = clampInt(options?.maxChunks ?? DEFAULT_MAX_CHUNKS, DEFAULT_MAX_CHUNKS, 1, 500);
  return { maxChars, overlap, maxChunks };
}

/**
 * Pick a cut position near `limit` preferring paragraph, then line, then
 * sentence boundaries, and finally any whitespace. Returns -1 when no
 * reasonable boundary exists and the caller must cut hard.
 */
function findCut(text: string, start: number, limit: number): number {
  if (limit >= text.length) return text.length;
  const windowStart = Math.max(start + Math.floor((limit - start) * 0.6), start + 1);
  const window = text.slice(windowStart, limit);
  const boundaries = ["\n\n", "\n", "。", "；", ". ", "; ", " "];
  for (const boundary of boundaries) {
    const position = window.lastIndexOf(boundary);
    if (position >= 0) {
      return windowStart + position + boundary.length;
    }
  }
  return -1;
}

/**
 * Split `text` into overlapping chunks without breaking surrogate pairs.
 * Trailing whitespace after a cut is skipped so the next chunk does not start
 * with an empty line.
 */
export function splitIntoChunks(text: string, options?: ChunkOptions): ChunkPlan {
  const { maxChars, overlap, maxChunks } = normalizeOptions(options);
  const source = String(text ?? "");
  const totalChars = source.length;
  if (!totalChars) {
    return { chunks: [], totalChars: 0, coveredChars: 0, truncatedChars: 0 };
  }

  const chunks: SourceChunk[] = [];
  let cursor = 0;
  while (cursor < totalChars && chunks.length < maxChunks) {
    const limit = Math.min(cursor + maxChars, totalChars);
    let end = findCut(source, cursor, limit);
    if (end <= cursor) end = limit;
    // Never split a surrogate pair: a high surrogate as the last code unit
    // means the low surrogate belongs to this chunk.
    if (end < totalChars) {
      const code = source.charCodeAt(end - 1);
      if (code >= 0xd800 && code <= 0xdbff) end -= 1;
    }
    if (end <= cursor) end = Math.min(cursor + maxChars, totalChars);

    chunks.push({ index: chunks.length, start: cursor, end, text: source.slice(cursor, end) });
    if (end >= totalChars) break;

    let next = end - overlap;
    // Skip whitespace at the beginning of the next chunk.
    while (next < end && /\s/.test(source[next] ?? "")) next += 1;
    if (next <= cursor) next = end;
    cursor = Math.min(next, totalChars);
  }

  const coveredChars = chunks.length ? chunks[chunks.length - 1].end : 0;
  return {
    chunks,
    totalChars,
    coveredChars,
    truncatedChars: Math.max(0, totalChars - coveredChars),
  };
}

function termsOf(candidate: Candidate): string[] {
  const terms = [candidate.label, ...(candidate.aliases ?? []), candidate.id];
  return Array.from(
    new Set(
      terms
        .map((term) => String(term ?? "").trim().toLowerCase())
        .filter((term) => term.length >= 2),
    ),
  );
}

function countOccurrences(haystack: string, needle: string): number {
  if (!needle) return 0;
  let count = 0;
  let index = haystack.indexOf(needle);
  while (index >= 0 && count < 50) {
    count += 1;
    index = haystack.indexOf(needle, index + needle.length);
  }
  return count;
}

export type PickCandidateOptions = {
  /** Upper bound of candidates sent to the model for one chunk. */
  maxCandidates?: number;
  /** Candidates are kept when their score is at least this ratio of the best score. */
  scoreFloorRatio?: number;
};

/**
 * Score candidates by literal mention frequency and keep the most relevant.
 * Sorting is stable (score desc, then original order) so repeated runs produce
 * the same subset.
 */
export function pickCandidateSubset(
  chunkText: string,
  candidates: Candidate[],
  options?: PickCandidateOptions,
): { candidates: Candidate[]; dropped: number } {
  const maxCandidates = clampInt(options?.maxCandidates ?? 60, 60, 1, 400);
  const floorRatio = Math.min(1, Math.max(0, options?.scoreFloorRatio ?? 0));
  const haystack = String(chunkText ?? "").toLowerCase();
  if (!candidates.length) return { candidates: [], dropped: 0 };

  const scored = candidates.map((candidate, order) => {
    const score = termsOf(candidate).reduce(
      (total, term) => total + countOccurrences(haystack, term),
      0,
    );
    return { candidate, score, order };
  });

  const best = scored.reduce((max, item) => Math.max(max, item.score), 0);
  const threshold = best > 0 ? Math.ceil(best * floorRatio) : 0;
  const kept = scored
    .filter((item) => item.score > 0 || best === 0)
    .filter((item) => item.score >= threshold)
    .sort((left, right) => right.score - left.score || left.order - right.order)
    .slice(0, maxCandidates)
    .sort((left, right) => left.order - right.order)
    .map((item) => item.candidate);

  return { candidates: kept, dropped: candidates.length - kept.length };
}

export function selectCandidatesForChunks(
  chunks: SourceChunk[],
  candidates: Candidate[],
  options?: PickCandidateOptions,
): CandidateSelection[] {
  return chunks.map((chunk) => {
    const picked = pickCandidateSubset(chunk.text, candidates, options);
    return { chunkIndex: chunk.index, candidates: picked.candidates, dropped: picked.dropped };
  });
}

function asArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function readString(record: Record<string, unknown>, key: string): string {
  const value = record[key];
  return typeof value === "string" ? value.trim() : "";
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function objectKey(item: unknown): string {
  const record = asRecord(item);
  if (!record) return "";
  const id = readString(record, "id") || readString(record, "name");
  return id.toLowerCase();
}

function relationKey(item: unknown): string {
  const record = asRecord(item);
  if (!record) return "";
  const id = readString(record, "id");
  if (id) return id.toLowerCase();
  const name = readString(record, "name").toLowerCase();
  const source = readString(record, "source").toLowerCase();
  const target = readString(record, "target").toLowerCase();
  return `${name}|${source}|${target}`;
}

function namedKey(item: unknown): string {
  const record = asRecord(item);
  if (!record) return "";
  const id = readString(record, "id");
  if (id) return id.toLowerCase();
  const name = readString(record, "name");
  if (name) return name.toLowerCase();
  return JSON.stringify(record).slice(0, 120);
}

function mergeByKey(
  buckets: Array<{ items: unknown[]; key: (item: unknown) => string; seen: Set<string> }>,
): { items: unknown[]; duplicates: number } {
  const merged: unknown[] = [];
  const seen = new Set<string>();
  let duplicates = 0;
  for (const bucket of buckets) {
    for (const item of bucket.items) {
      const key = bucket.key(item);
      if (!key) continue;
      if (seen.has(key)) {
        duplicates += 1;
        continue;
      }
      seen.add(key);
      merged.push(item);
    }
  }
  return { items: merged, duplicates };
}

/**
 * Merge per-chunk fragments. Records are de-duplicated by id (relations fall
 * back to name+source+target), the first occurrence wins, and the metadata of
 * the first non-empty fragment is kept.
 */
export function mergeChunkIrResults(results: ChunkResult[]): MergeResult {
  const ordered = [...results].sort((left, right) => left.chunkIndex - right.chunkIndex);
  const fragments: OntologyFragment[] = [];
  for (const result of ordered) {
    const fragment = asRecord(result.raw);
    if (fragment) fragments.push(fragment as OntologyFragment);
  }

  const first = fragments[0] ?? {};
  const objects = mergeByKey(
    fragments.map((fragment) => ({
      items: asArray(fragment.objectTypes),
      key: objectKey,
      seen: new Set<string>(),
    })),
  );
  const relations = mergeByKey(
    fragments.map((fragment) => ({
      items: asArray(fragment.relations),
      key: relationKey,
      seen: new Set<string>(),
    })),
  );
  const actionTypes = mergeByKey(
    fragments.map((fragment) => ({
      items: asArray(fragment.actionTypes),
      key: namedKey,
      seen: new Set<string>(),
    })),
  );
  const riskTypes = mergeByKey(
    fragments.map((fragment) => ({
      items: asArray(fragment.riskTypes),
      key: namedKey,
      seen: new Set<string>(),
    })),
  );
  const conceptGroups = mergeByKey(
    fragments.map((fragment) => ({
      items: asArray(fragment.conceptGroups),
      key: namedKey,
      seen: new Set<string>(),
    })),
  );

  const raw: OntologyFragment = {
    networkId: readString(first as Record<string, unknown>, "networkId") || undefined,
    networkName: readString(first as Record<string, unknown>, "networkName") || undefined,
    description: readString(first as Record<string, unknown>, "description") || undefined,
    objectTypes: objects.items,
    relations: relations.items,
    actionTypes: actionTypes.items,
    riskTypes: riskTypes.items,
    conceptGroups: conceptGroups.items,
  };

  return {
    raw,
    stats: {
      objects: objects.items.length,
      relations: relations.items.length,
      actionTypes: actionTypes.items.length,
      riskTypes: riskTypes.items.length,
      duplicateObjects: objects.duplicates,
      duplicateRelations: relations.duplicates,
      duplicateActionTypes: actionTypes.duplicates,
      duplicateRiskTypes: riskTypes.duplicates,
    },
  };
}

/** Detect relation endpoints that point at objects that were never extracted. */
export function findDanglingRelations(raw: OntologyFragment): string[] {
  const objectIds = new Set(
    asArray(raw.objectTypes)
      .map((item) => asRecord(item))
      .map((record) => (record ? readString(record, "id").toLowerCase() : ""))
      .filter(Boolean),
  );
  const dangling: string[] = [];
  for (const item of asArray(raw.relations)) {
    const record = asRecord(item);
    if (!record) continue;
    const source = readString(record, "source").toLowerCase();
    const target = readString(record, "target").toLowerCase();
    if (!source || !target) {
      dangling.push(readString(record, "id") || readString(record, "name") || "unknown");
      continue;
    }
    if (!objectIds.has(source) || !objectIds.has(target)) {
      dangling.push(readString(record, "id") || readString(record, "name") || `${source}->${target}`);
    }
  }
  return dangling;
}

export type ChunkOutcome = {
  chunkIndex: number;
  ok: boolean;
  raw?: unknown;
  error?: string;
  durationMs: number;
  candidates: number;
};

export type ChunkedRunOptions = {
  chunk?: ChunkOptions;
  /** How many chunks are processed at the same time. */
  concurrency?: number;
  /** Candidates used to build per-chunk whitelists (optional). */
  candidates?: Candidate[];
  maxCandidates?: number;
  /** Called for every chunk; may be async. */
  extract: (input: {
    chunk: SourceChunk;
    chunkIndex: number;
    candidates: Candidate[];
  }) => Promise<{ raw: unknown } | { error: string }>;
};

export type ChunkedRun = {
  plan: ChunkPlan;
  result: MergeResult;
  outcomes: ChunkOutcome[];
  warnings: string[];
  failedChunks: number;
  /** True when every chunk failed (caller should fall back). */
  failed: boolean;
};

async function runPool<T>(items: T[], concurrency: number, worker: (item: T) => Promise<void>): Promise<void> {
  let cursor = 0;
  const size = Math.max(1, Math.min(concurrency, items.length || 1));
  const runners = Array.from({ length: size }, async () => {
    while (cursor < items.length) {
      const index = cursor;
      cursor += 1;
      await worker(items[index]);
    }
  });
  await Promise.all(runners);
}

/**
 * Run extraction chunk by chunk, merge the fragments and report per-chunk
 * outcomes. Chunks are independent: a failed chunk does not abort the run, and
 * the caller can decide whether enough fragments were produced.
 */
export async function runChunkedExtraction(input: {
  text: string;
  options?: ChunkOptions;
  concurrency?: number;
  candidates?: Candidate[];
  maxCandidates?: number;
  extract: ChunkedRunOptions["extract"];
}): Promise<ChunkedRun> {
  const plan = splitIntoChunks(input.text, input.options);
  const warnings: string[] = [];
  if (!plan.chunks.length) {
    return {
      plan,
      result: mergeChunkIrResults([]),
      outcomes: [],
      warnings: ["输入为空，未进行分块抽取"],
      failedChunks: 0,
      failed: false,
    };
  }
  if (plan.truncatedChars > 0) {
    warnings.push(
      `源文本超出分块上限，末尾 ${plan.truncatedChars} 个字符未参与抽取（已覆盖 ${plan.coveredChars}/${plan.totalChars}）`,
    );
  }

  const selections = input.candidates?.length
    ? selectCandidatesForChunks(plan.chunks, input.candidates, {
        maxCandidates: input.maxCandidates,
      })
    : null;
  const selectionByIndex = new Map(
    (selections ?? []).map((selection) => [selection.chunkIndex, selection.candidates]),
  );

  const outcomes: ChunkOutcome[] = plan.chunks.map((chunk) => ({
    chunkIndex: chunk.index,
    ok: false,
    durationMs: 0,
    candidates: selectionByIndex.get(chunk.index)?.length ?? 0,
  }));

  await runPool(plan.chunks, input.concurrency ?? 2, async (chunk) => {
    const candidates = selectionByIndex.get(chunk.index) ?? [];
    const startedAt = Date.now();
    const outcome = outcomes[chunk.index];
    try {
      const result = await input.extract({ chunk, chunkIndex: chunk.index, candidates });
      outcome.durationMs = Date.now() - startedAt;
      if ("raw" in result) {
        outcome.ok = true;
        outcome.raw = result.raw;
      } else {
        outcome.error = result.error;
      }
    } catch (error) {
      outcome.durationMs = Date.now() - startedAt;
      outcome.error = error instanceof Error ? error.message : "分块抽取失败";
    }
  });

  const successful = outcomes.filter((outcome) => outcome.ok);
  const failedChunks = outcomes.length - successful.length;
  const merged = mergeChunkIrResults(
    successful.map((outcome) => ({ chunkIndex: outcome.chunkIndex, raw: outcome.raw })),
  );
  const dangling = findDanglingRelations(merged.raw);
  if (dangling.length) {
    warnings.push(`合并后有 ${dangling.length} 条关系的端点不在对象列表中，已保留待校验`);
  }
  if (failedChunks > 0) {
    warnings.push(
      `${failedChunks}/${outcomes.length} 个分块抽取失败${successful.length ? "，已用成功分块合并" : ""}`,
    );
  }

  return {
    plan,
    result: merged,
    outcomes,
    warnings,
    failedChunks,
    failed: successful.length === 0,
  };
}
