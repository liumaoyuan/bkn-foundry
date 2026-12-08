/**
 * Synonym object merging (M2 step 2).
 *
 * Chunked extraction can surface the same business entity under different
 * names ("设备" / "装备" / "机械设备"). After normalizing the IR we merge such
 * objects into one canonical object, remap relation endpoints and keep a
 * decision list for the report. Merging is conservative: exact normalized
 * equality, alias containment, or short-name containment without a
 * qualifier suffix (类型/状态/记录…).
 */
import type { IrProperty, OntologyIr } from "./types/ir.js";

export type SynonymMergeDecision = {
  canonicalId: string;
  canonicalName: string;
  mergedIds: string[];
  mergedNames: string[];
  reason: "name-equal" | "name-contained";
};

export type SynonymMergeResult = {
  ir: OntologyIr;
  decisions: SynonymMergeDecision[];
  droppedSelfRelations: number;
};

const QUALIFIER_SUFFIX = /(类型|分类|类别|状态|记录|清单|明细|日志|配置|参数|枚举|字典|字典项)$/;
const TRAILING_NOISE = /(数据表|信息表|数据|信息|记录表|表)$/;

/** Normalized comparison key for an object name. */
export function normalizeObjectName(name: string): string {
  let text = String(name ?? "")
    .normalize("NFKC")
    .toLowerCase()
    .replace(/[\s_\-·/\\（）()【】[\]]+/g, "")
    .replace(/[，。,.、:：；;"'“”‘’]+$/g, "");
  if (text.length > 2) {
    text = text.replace(TRAILING_NOISE, "");
  }
  return text;
}

function mergeReason(a: string, b: string): SynonymMergeDecision["reason"] | null {
  if (!a || !b) return null;
  if (a === b) return "name-equal";
  const [short, long] = a.length <= b.length ? [a, b] : [b, a];
  if (short.length < 2 || !long.includes(short)) return null;
  if (QUALIFIER_SUFFIX.test(long)) return null;
  if (short.length / long.length < 0.5) return null;
  return "name-contained";
}

function mergeProperties(canonical: IrProperty[], extra: IrProperty[]): IrProperty[] {
  const byName = new Map<string, IrProperty>();
  for (const property of canonical) byName.set(property.name, property);
  for (const property of extra) {
    const existing = byName.get(property.name);
    if (!existing) {
      byName.set(property.name, property);
      continue;
    }
    byName.set(property.name, {
      ...existing,
      description:
        (existing.description?.length ?? 0) >= (property.description?.length ?? 0)
          ? existing.description
          : property.description,
      mappedField: existing.mappedField ?? property.mappedField,
      evidence: [...(existing.evidence ?? []), ...(property.evidence ?? [])],
    });
  }
  return [...byName.values()];
}

/**
 * Merge synonym object types inside one IR. Relations pointing at merged ids are
 * remapped to the canonical id; relation duplicates are left to
 * `dedupeRelations` after the merge.
 */
export function mergeSynonymObjects(ir: OntologyIr): SynonymMergeResult {
  const objects = ir.objectTypes ?? [];
  if (objects.length < 2) {
    return { ir, decisions: [], droppedSelfRelations: 0 };
  }

  const keys = objects.map((item) => normalizeObjectName(item.name));
  const parent = objects.map((_, index) => index);
  const find = (index: number): number => {
    let current = index;
    while (parent[current] !== current) {
      parent[current] = parent[parent[current]];
      current = parent[current];
    }
    return current;
  };
  const union = (left: number, right: number) => {
    const rootLeft = find(left);
    const rootRight = find(right);
    if (rootLeft !== rootRight) parent[rootRight] = rootLeft;
  };

  const reasons = new Map<string, SynonymMergeDecision["reason"]>();
  for (let i = 0; i < objects.length; i += 1) {
    for (let j = i + 1; j < objects.length; j += 1) {
      const reason = mergeReason(keys[i], keys[j]);
      if (!reason) continue;
      union(i, j);
      const key = `${Math.min(i, j)}-${Math.max(i, j)}`;
      reasons.set(key, reason);
    }
  }

  const groups = new Map<number, number[]>();
  objects.forEach((_, index) => {
    const root = find(index);
    const bucket = groups.get(root) ?? [];
    bucket.push(index);
    groups.set(root, bucket);
  });

  const decisions: SynonymMergeDecision[] = [];
  const remap = new Map<string, string>();
  const keptObjects: OntologyIr["objectTypes"] = [];

  for (const indices of groups.values()) {
    if (indices.length === 1) {
      keptObjects.push(objects[indices[0]]);
      continue;
    }
    // Canonical: most properties, then shortest name, then first occurrence.
    const canonicalIndex = [...indices].sort((left, right) => {
      const byProperties = (objects[right].properties?.length ?? 0) - (objects[left].properties?.length ?? 0);
      if (byProperties !== 0) return byProperties;
      const byLength = objects[left].name.length - objects[right].name.length;
      if (byLength !== 0) return byLength;
      return left - right;
    })[0];
    const canonical = objects[canonicalIndex];
    let properties = canonical.properties ?? [];
    const tags = new Set(canonical.tags ?? []);
    const evidence = [...(canonical.evidence ?? [])];
    let description = canonical.description;
    for (const index of indices) {
      if (index === canonicalIndex) continue;
      const other = objects[index];
      properties = mergeProperties(properties, other.properties ?? []);
      for (const tag of other.tags ?? []) tags.add(tag);
      evidence.push(...(other.evidence ?? []));
      if ((other.description?.length ?? 0) > (description?.length ?? 0)) {
        description = other.description;
      }
      remap.set(other.id, canonical.id);
    }
    keptObjects.push({
      ...canonical,
      description,
      properties,
      tags: tags.size ? [...tags] : undefined,
      evidence: evidence.length ? evidence : undefined,
      sourceTable: canonical.sourceTable ?? indices.map((index) => objects[index].sourceTable).find(Boolean),
    });

    const key = `${Math.min(...indices)}-${Math.max(...indices)}`;
    const reason =
      [...reasons.entries()].find(([range]) => range.split("-").some((value) => indices.includes(Number(value))))?.[1] ??
      "name-equal";
    decisions.push({
      canonicalId: canonical.id,
      canonicalName: canonical.name,
      mergedIds: indices.filter((index) => index !== canonicalIndex).map((index) => objects[index].id),
      mergedNames: indices.filter((index) => index !== canonicalIndex).map((index) => objects[index].name),
      reason: reasons.get(key) ?? reason,
    });
  }

  if (!decisions.length) {
    return { ir, decisions: [], droppedSelfRelations: 0 };
  }

  let droppedSelfRelations = 0;
  const relations = (ir.relations ?? [])
    .map((relation) => ({
      ...relation,
      source: remap.get(relation.source) ?? relation.source,
      target: remap.get(relation.target) ?? relation.target,
    }))
    .filter((relation) => {
      if (relation.source !== relation.target) return true;
      droppedSelfRelations += 1;
      return false;
    });

  const actionTypes = (ir.actionTypes ?? []).map((action) => ({
    ...action,
    boundObject: remap.get(action.boundObject) ?? action.boundObject,
  }));
  const conceptGroups = (ir.conceptGroups ?? []).map((group) => ({
    ...group,
    objectTypes: [...new Set((group.objectTypes ?? []).map((id) => remap.get(id) ?? id))],
  }));

  return {
    ir: { ...ir, objectTypes: keptObjects, relations, actionTypes, conceptGroups },
    decisions,
    droppedSelfRelations,
  };
}
