import type { IrObjectType, IrProperty, OntologyIr } from "./types/ir.js";

export type ExtractionPreset = "concise" | "standard" | "detailed" | "custom";

export type ExtractionGranularity = {
  attributesAsProperties: boolean;
  mergeSynonyms: boolean;
  keepActionsRisks: boolean;
};

export type ExtractionConstraintActions = {
  demote: boolean;
  merge: boolean;
  drop: boolean;
};

export type ExtractionConstraints = {
  preset: ExtractionPreset;
  targetObjects?: { min: number; max: number };
  targetRelations?: { min: number; max: number };
  maxPropertiesPerObject?: number;
  minRelationsPerObject?: number;
  granularity: ExtractionGranularity;
  actions?: ExtractionConstraintActions;
};

export type ExtractionDemotion = { name: string; host: string };

export type ExtractionConstraintSummary = {
  demotedObjects: ExtractionDemotion[];
  mergedObjects: ExtractionDemotion[];
  droppedObjects: string[];
  warnings: string[];
};

export const PRESET_TARGETS: Record<Exclude<ExtractionPreset, "custom">, { min: number; max: number }> = {
  concise: { min: 4, max: 6 },
  standard: { min: 8, max: 12 },
  detailed: { min: 12, max: 20 },
};

const PRESETS: ExtractionPreset[] = ["concise", "standard", "detailed", "custom"];

const DEFAULT_ACTIONS: ExtractionConstraintActions = { demote: true, merge: true, drop: true };

function readInt(value: unknown, fallback: number, min: number, max: number): number {
  const parsed = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.min(max, Math.max(min, Math.round(parsed)));
}

function readRange(value: unknown, minFallback: number, maxFallback: number): { min: number; max: number } | undefined {
  if (!value || typeof value !== "object") return undefined;
  const source = value as Record<string, unknown>;
  const min = readInt(source.min, minFallback, 0, 200);
  const max = Math.max(min, readInt(source.max, Math.max(min, maxFallback), 0, 200));
  return { min, max };
}

function readActions(raw: unknown): ExtractionConstraintActions {
  if (!raw || typeof raw !== "object") return { ...DEFAULT_ACTIONS };
  const source = raw as Record<string, unknown>;
  return {
    demote: source.demote !== false,
    merge: source.merge !== false,
    drop: source.drop !== false,
  };
}

/** 容错读取抽取约束；缺省为「精简」，与产品默认一致。 */
export function readExtractionConstraints(raw: unknown): ExtractionConstraints {
  const source = (raw ?? {}) as Record<string, unknown>;
  const preset = PRESETS.includes(source.preset as ExtractionPreset)
    ? (source.preset as ExtractionPreset)
    : "concise";
  const granularitySource = (source.granularity ?? {}) as Record<string, unknown>;
  const granularity: ExtractionGranularity = {
    attributesAsProperties: granularitySource.attributesAsProperties !== false,
    mergeSynonyms: granularitySource.mergeSynonyms !== false,
    keepActionsRisks: granularitySource.keepActionsRisks !== false,
  };
  const actions = readActions(source.actions);

  if (preset !== "custom") {
    const target = PRESET_TARGETS[preset];
    return {
      preset,
      targetObjects: { min: target.min, max: target.max },
      maxPropertiesPerObject: 12,
      minRelationsPerObject: 1,
      granularity,
      actions,
    };
  }

  const targetSource = (source.targetObjects ?? {}) as Record<string, unknown>;
  const min = readInt(targetSource.min, 4, 1, 50);
  const max = Math.max(min, readInt(targetSource.max, Math.max(min, 8), 1, 50));
  return {
    preset,
    targetObjects: { min, max },
    targetRelations: readRange(source.targetRelations, 0, 60),
    maxPropertiesPerObject: readInt(source.maxPropertiesPerObject, 12, 1, 60),
    minRelationsPerObject: readInt(source.minRelationsPerObject, 1, 0, 20),
    granularity,
    actions,
  };
}

/** 供提示词使用的约束段（中文）。 */
export function buildConstraintHint(constraints: ExtractionConstraints): string {
  const target = constraints.targetObjects ?? { min: 4, max: 6 };
  const lines = [
    "抽取约束（必须尽量遵守）：",
    `1. 目标对象数 ${target.min}–${target.max} 个，宁可少而精；不要把每一个名词或字段都建成对象。`,
    `2. 每个对象的属性不超过 ${constraints.maxPropertiesPerObject ?? 12} 个。`,
  ];
  if (constraints.granularity.attributesAsProperties) {
    lines.push(
      "3. 字段型概念（如 学历、经历、职称、备注、状态、编号、日期、数量、地址）只作为属性，不要单独建对象。",
      "4. 仅被一个对象引用、自身只含编号/名称/类型等属性的子结构，不单独建对象。",
      "5. 纯关联表（只有两个外键）不要单独建对象，用关系表达。",
    );
  }
  if (constraints.granularity.mergeSynonyms) {
    lines.push("6. 同义或近义概念合并为一个对象，用属性或描述承载差异。");
  }
  if (constraints.targetRelations) {
    lines.push(
      `7. 关系数量控制在 ${constraints.targetRelations.min}–${constraints.targetRelations.max} 条，优先表达核心业务关联。`,
    );
  } else {
    lines.push("7. 关系数应与来源表/材料的规模相匹配，不要为了每个字段都造关系。");
  }
  if (!constraints.granularity.keepActionsRisks) {
    lines.push("8. 本次不要求输出行动类型与风险类型。");
  }
  return lines.join("\n");
}

function copyIr(ir: OntologyIr): OntologyIr {
  return JSON.parse(JSON.stringify(ir)) as OntologyIr;
}

function remapRelations(ir: OntologyIr, mapping: Map<string, string>): void {
  const resolve = (id: string) => mapping.get(id) ?? id;
  const seen = new Set<string>();
  const relations = [];
  for (const relation of ir.relations) {
    const source = resolve(relation.source);
    const target = resolve(relation.target);
    if (source === target) continue;
    const key = `${source}|${target}|${relation.name}`;
    if (seen.has(key)) continue;
    seen.add(key);
    relations.push({ ...relation, source, target });
  }
  ir.relations = relations;
  for (const action of ir.actionTypes ?? []) {
    const mapped = mapping.get(action.boundObject);
    if (mapped) action.boundObject = mapped;
  }
}

function uniquePropertyName(properties: IrProperty[], base: string): string {
  const used = new Set(properties.map((property) => property.name));
  if (!used.has(base)) return base;
  let index = 2;
  while (used.has(`${base}_${index}`)) index += 1;
  return `${base}_${index}`;
}

function mergeInto(host: IrObjectType, guest: IrObjectType): ExtractionDemotion {
  for (const property of guest.properties) {
    const name = uniquePropertyName(host.properties, property.name);
    host.properties.push({ ...property, name });
  }
  return { name: guest.name, host: host.name };
}

/** 按约束执行确定性后处理：同表降级、同义合并、超预算合并、孤立裁剪。 */
export function applyExtractionConstraints(
  ir: OntologyIr,
  constraints: ExtractionConstraints,
): { ir: OntologyIr; summary: ExtractionConstraintSummary } {
  const result = copyIr(ir);
  const summary: ExtractionConstraintSummary = {
    demotedObjects: [],
    mergedObjects: [],
    droppedObjects: [],
    warnings: [],
  };
  const target = constraints.targetObjects ?? { min: 4, max: 6 };
  const maxProperties = constraints.maxPropertiesPerObject ?? 12;
  const actions = constraints.actions ?? DEFAULT_ACTIONS;

  // 1) 同一来源表的多个对象：保留属性最多的为主对象，其余降为属性。
  if (actions.demote) {
    const byTable = new Map<string, IrObjectType[]>();
    for (const object of result.objectTypes) {
      if (!object.sourceTable) continue;
      const list = byTable.get(object.sourceTable) ?? [];
      list.push(object);
      byTable.set(object.sourceTable, list);
    }
    const demoted = new Map<string, string>();
    for (const group of byTable.values()) {
      if (group.length < 2) continue;
      const sorted = [...group].sort((a, b) => b.properties.length - a.properties.length);
      const host = sorted[0];
      for (const guest of sorted.slice(1)) {
        const propertyName = uniquePropertyName(host.properties, guest.name);
        host.properties.push({
          name: propertyName,
          displayName: guest.name,
          type: "string",
          description: guest.description,
        });
        if (host.properties.length > maxProperties) {
          summary.warnings.push(`对象「${host.name}」属性超过 ${maxProperties} 个，建议人工精简`);
        }
        demoted.set(guest.id, host.id);
        summary.demotedObjects.push({ name: guest.name, host: host.name });
      }
    }
    if (demoted.size > 0) {
      result.objectTypes = result.objectTypes.filter((object) => !demoted.has(object.id));
      remapRelations(result, demoted);
    }
  }

  // 2) 同义合并（按归一化名称，词典由调用方决定是否启用）。
  if (actions.merge && constraints.granularity.mergeSynonyms) {
    const byName = new Map<string, IrObjectType[]>();
    for (const object of result.objectTypes) {
      const key = object.name.replace(/[\s_\-（）()]/g, "").toLowerCase();
      const list = byName.get(key) ?? [];
      list.push(object);
      byName.set(key, list);
    }
    const synonymMap = new Map<string, string>();
    for (const group of byName.values()) {
      if (group.length < 2) continue;
      const sorted = [...group].sort((a, b) => b.properties.length - a.properties.length);
      const host = sorted[0];
      for (const guest of sorted.slice(1)) {
        summary.mergedObjects.push(mergeInto(host, guest));
        synonymMap.set(guest.id, host.id);
      }
    }
    if (synonymMap.size > 0) {
      result.objectTypes = result.objectTypes.filter((object) => !synonymMap.has(object.id));
      remapRelations(result, synonymMap);
    }
  }

  // 3) 超预算：把关系最少、属性最少的对象并入其邻居。
  if (actions.merge) {
    const degreeOf = (id: string) =>
      result.relations.filter((relation) => relation.source === id || relation.target === id).length;
    let guard = 0;
    while (result.objectTypes.length > target.min && result.objectTypes.length > target.max && guard < 100) {
      guard += 1;
      const candidates = [...result.objectTypes].sort(
        (a, b) => degreeOf(a.id) - degreeOf(b.id) || a.properties.length - b.properties.length,
      );
      const guest = candidates[0];
      const neighbourId = result.relations
        .filter((relation) => relation.source === guest.id || relation.target === guest.id)
        .map((relation) => (relation.source === guest.id ? relation.target : relation.source))
        .find((id) => id !== guest.id);
      const host = neighbourId
        ? result.objectTypes.find((object) => object.id === neighbourId)
        : [...result.objectTypes].sort((a, b) => b.properties.length - a.properties.length)[0];
      if (!host || host.id === guest.id) break;
      summary.mergedObjects.push(mergeInto(host, guest));
      result.objectTypes = result.objectTypes.filter((object) => object.id !== guest.id);
      remapRelations(result, new Map([[guest.id, host.id]]));
    }
  }

  // 4) 孤立裁剪：没有关系、属性很少且仍高于目标下限时丢弃。
  if (actions.drop && result.objectTypes.length > target.min) {
    const connected = new Set<string>();
    for (const relation of result.relations) {
      connected.add(relation.source);
      connected.add(relation.target);
    }
    for (const object of [...result.objectTypes]) {
      if (result.objectTypes.length <= target.min) break;
      if (connected.has(object.id) || object.properties.length > 2) continue;
      result.objectTypes = result.objectTypes.filter((item) => item.id !== object.id);
      summary.droppedObjects.push(object.name);
    }
  }

  if (result.objectTypes.length > target.max) {
    summary.warnings.push(`对象数 ${result.objectTypes.length} 仍高于目标上限 ${target.max}，可手动合并`);
  }
  return { ir: result, summary };
}

/** 只预览后处理结果（不修改调用方数据），供前端「精炼前确认」。 */
export function previewExtractionConstraints(
  ir: OntologyIr,
  constraints: ExtractionConstraints,
): {
  summary: ExtractionConstraintSummary;
  before: { objects: number; relations: number };
  after: { objects: number; relations: number };
} {
  const applied = applyExtractionConstraints(ir, constraints);
  return {
    summary: applied.summary,
    before: { objects: ir.objectTypes.length, relations: ir.relations.length },
    after: {
      objects: applied.ir.objectTypes.length,
      relations: applied.ir.relations.length,
    },
  };
}
