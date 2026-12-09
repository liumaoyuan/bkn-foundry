/**
 * Candidate whitelist sources for chunked extraction (M2 step 2).
 *
 * A chunk only sees a slice of a large document, so per-chunk prompts get a
 * shared candidate list to keep object naming stable across chunks. Candidates
 * come from (a) the caller (data table headers / schema baseline) or (b) a
 * cheap "propose names" pass over the document head and tail.
 */
import type { Candidate } from "./chunking.js";
import type { OntologyIr } from "./types/ir.js";
import type { Schema } from "./schema.js";

/** Hard cap on how many candidates are handed to the chunk selector. */
export const MAX_AUTO_CANDIDATES = 40;

export type CandidateName = { name: string; aliases?: string[] };

export type ProposeCandidates = (text: string) => Promise<CandidateName[]>;

function normalizeLabel(value: string): string {
  return String(value ?? "")
    .normalize("NFKC")
    .trim()
    .replace(/\s+/g, " ");
}

/** Build a stable slug id for a Chinese or English candidate label. */
export function slugifyCandidate(label: string, used?: Set<string>): string {
  const text = normalizeLabel(label)
    .toLowerCase()
    .replace(/[^\p{Letter}\p{Number}]+/gu, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 48);
  let id = text || "candidate";
  if (used) {
    let index = 2;
    const base = id;
    while (used.has(id)) {
      id = `${base}_${index}`;
      index += 1;
    }
    used.add(id);
  }
  return id;
}

/** Convert named candidate descriptions (or plain labels) into chunking candidates. */
export function toObjectCandidates(
  names: Array<string | CandidateName>,
  max = MAX_AUTO_CANDIDATES,
): Candidate[] {
  const used = new Set<string>();
  const result: Candidate[] = [];
  const seen = new Set<string>();
  for (const item of names) {
    const descriptor: CandidateName = typeof item === "string" ? { name: item } : item;
    const label = normalizeLabel(descriptor?.name);
    if (!label) continue;
    const key = label.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    result.push({
      id: slugifyCandidate(label, used),
      label,
      kind: "object",
      aliases: (descriptor.aliases ?? [])
        .map((alias) => normalizeLabel(alias))
        .filter((alias) => alias && alias.toLowerCase() !== key),
    });
    if (result.length >= max) break;
  }
  return result;
}

/** Candidates inferred from a parsed database schema (table level). */
export function candidatesFromSchema(schema: Schema | null | undefined): Candidate[] {
  if (!schema?.tables?.length) return [];
  const names: CandidateName[] = [];
  for (const table of schema.tables) {
    const label = normalizeLabel(table.comment ?? "") || normalizeLabel(table.name);
    if (!label) continue;
    const aliases = new Set<string>();
    if (table.name) aliases.add(normalizeLabel(table.name));
    if (table.comment) aliases.add(normalizeLabel(table.comment));
    aliases.delete(label);
    names.push({ name: label, aliases: [...aliases] });
  }
  return toObjectCandidates(names);
}

/** Candidates taken from an existing draft (incremental evolution). */
export function candidatesFromIr(ir: OntologyIr | null | undefined): Candidate[] {
  if (!ir?.objectTypes?.length) return [];
  return toObjectCandidates(
    ir.objectTypes.map((item) => ({ name: item.name || item.id })),
  );
}

/** Merge candidate lists, keeping the first occurrence and unioning aliases. */
export function mergeCandidateLists(...lists: Array<Candidate[] | undefined>): Candidate[] {
  const byKey = new Map<string, Candidate>();
  const order: string[] = [];
  for (const list of lists) {
    for (const candidate of list ?? []) {
      const key = (candidate.label || candidate.id).toLowerCase();
      const existing = byKey.get(key);
      if (!existing) {
        byKey.set(key, { ...candidate, aliases: [...(candidate.aliases ?? [])] });
        order.push(key);
        continue;
      }
      const aliases = new Set([...(existing.aliases ?? []), ...(candidate.aliases ?? [])]);
      aliases.delete(existing.label);
      existing.aliases = [...aliases];
    }
  }
  return order
    .map((key) => byKey.get(key))
    .filter((candidate): candidate is Candidate => Boolean(candidate))
    .slice(0, MAX_AUTO_CANDIDATES);
}

/** Head + tail sample used by the propose pass, cheap enough for one call. */
export function buildCandidateSample(text: string, headChars = 8_000, tailChars = 4_000): string {
  const source = String(text ?? "");
  if (source.length <= headChars + tailChars) return source;
  return `${source.slice(0, headChars)}\n……（中段省略）……\n${source.slice(-tailChars)}`;
}

/**
 * Resolve candidates for a long text: explicit lists first, then a propose pass.
 * Failures are swallowed so extraction can still run without a whitelist.
 */
export async function resolveTextCandidates(input: {
  text: string;
  lists?: Array<Candidate[] | undefined>;
  propose?: ProposeCandidates;
}): Promise<Candidate[]> {
  const merged = mergeCandidateLists(...(input.lists ?? []));
  if (merged.length) return merged;
  if (!input.propose) return [];
  try {
    const names = await input.propose(buildCandidateSample(input.text));
    return toObjectCandidates(names);
  } catch {
    return [];
  }
}
