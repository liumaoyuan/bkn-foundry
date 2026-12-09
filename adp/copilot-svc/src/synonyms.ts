/**
 * Copyright (c) 2026 OpenBKN
 * SPDX-License-Identifier: LicenseRef-OpenBKN
 * Licensed under the OpenBKN License, a modified Apache 2.0 with Additional
 * Conditions. See LICENSE for the full text.
 */

import type { OntologyIr, IrObjectType, IrProperty, IrRelation } from "./types/ir.js";

export type SynonymMember = {
  objectId: string;
  name: string;
  /** 为什么认为它和同一组其它成员是同义（面向界面展示）。 */
  reason: string;
};

export type SynonymGroup = {
  id: string;
  /** 建议保留的对象 id（合并时作为主对象）。 */
  canonicalId: string;
  canonicalName: string;
  members: SynonymMember[];
  confidence: "high" | "medium" | "low";
};

export type SynonymMerge = {
  objectIds: string[];
  canonicalId: string;
};

type ScoredPair = {
  left: IrObjectType;
  right: IrObjectType;
  score: number;
  reason: string;
};

/** 常见业务同义词族；每族第一项作为推荐的主名称。 */
const SYNONYM_FAMILIES: string[][] = [
  ["设备", "装备", "机械", "设施", "装置", "机器", "机台"],
  ["工单", "派工单", "维修单", "工作单", "任务单", "检修工单"],
  ["人员", "员工", "职工", "维修人员", "维修工", "工程师", "操作员"],
  ["部件", "零件", "组件", "配件", "元器件", "零部件"],
  ["故障", "缺陷", "异常", "失效", "问题", "故障事件"],
  ["备件", "备品", "备品备件", "库存件", "备件库存"],
  ["告警", "报警", "警报", "预警", "告警事件"],
  ["车间", "厂房", "生产车间", "工段"],
  ["位置", "地点", "安装位置", "位置信息"],
  ["供应商", "厂商", "供货商", "供应方"],
  ["客户", "顾客", "用户", "客户信息"],
  ["订单", "单据", "订货单", "销售订单"],
];

/** 名称归一化时去掉的通用后缀；「设备台账」与「设备」通常是同一概念。 */
const GENERIC_SUFFIXES = [
  "台账",
  "清单",
  "记录",
  "档案",
  "信息",
  "数据",
  "明细",
  "列表",
  "表",
];

const MAX_GROUPS = 20;
const PAIR_THRESHOLD = 0.6;

const normalizeName = (name: string): string =>
  name
    .toLowerCase()
    .replace(/[\s\u3000]+/g, "")
    .replace(/[（）()【】[\]{}<>《》「」“”"'`,，.。:：;；!！?？、\-_/\\|]/g, "");

const stripSuffix = (name: string): string => {
  let result = normalizeName(name);
  let changed = true;
  while (changed) {
    changed = false;
    for (const suffix of GENERIC_SUFFIXES) {
      if (result.length > suffix.length + 1 && result.endsWith(suffix)) {
        result = result.slice(0, result.length - suffix.length);
        changed = true;
      }
    }
  }
  return result;
};

const levenshtein = (left: string, right: string): number => {
  if (left === right) {
    return 0;
  }
  if (!left.length) {
    return right.length;
  }
  if (!right.length) {
    return left.length;
  }
  let previous = Array.from({ length: right.length + 1 }, (_, index) => index);
  for (let i = 1; i <= left.length; i += 1) {
    const current = [i];
    for (let j = 1; j <= right.length; j += 1) {
      const cost = left[i - 1] === right[j - 1] ? 0 : 1;
      current[j] = Math.min(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + cost);
    }
    previous = current;
  }
  return previous[right.length];
};

const familyOf = (name: string): string[] | undefined => {
  const core = stripSuffix(name);
  return SYNONYM_FAMILIES.find((family) =>
    family.some((member) => stripSuffix(member) === core),
  );
};

const propertyOverlap = (left: IrObjectType, right: IrObjectType): number => {
  const leftNames = new Set(left.properties.map((property) => normalizeName(property.name)));
  const rightNames = new Set(right.properties.map((property) => normalizeName(property.name)));
  if (leftNames.size === 0 || rightNames.size === 0) {
    return 0;
  }
  let shared = 0;
  for (const name of leftNames) {
    if (rightNames.has(name)) {
      shared += 1;
    }
  }
  return shared / Math.min(leftNames.size, rightNames.size);
};

const compareObjects = (left: IrObjectType, right: IrObjectType): { score: number; reason: string } => {
  const leftName = normalizeName(left.name);
  const rightName = normalizeName(right.name);
  const leftCore = stripSuffix(left.name);
  const rightCore = stripSuffix(right.name);

  if (leftName === rightName) {
    return { score: 1, reason: "归一化后名称相同" };
  }

  const sameFamily = familyOf(left.name) !== undefined && familyOf(right.name)?.some((member) => {
    const target = familyOf(left.name) ?? [];
    return target.includes(member);
  });
  if (sameFamily) {
    return { score: 0.95, reason: "常见同义词族" };
  }

  if (left.sourceTable && right.sourceTable && left.sourceTable.toLowerCase() === right.sourceTable.toLowerCase()) {
    return { score: 0.92, reason: "来源表相同" };
  }

  if (leftCore === rightCore) {
    return { score: 0.88, reason: "去掉通用后缀后名称相同" };
  }

  if (leftCore.length >= 2 && rightCore.length >= 2 && (leftCore.includes(rightCore) || rightCore.includes(leftCore))) {
    return { score: 0.74, reason: "名称存在包含关系" };
  }

  const overlap = propertyOverlap(left, right);
  if (overlap >= 0.6) {
    // 属性重合只能作为"辅助证据"：名称本身必须有共同字符，否则会把"设备/部件"这类
    // 恰好字段结构相似的强关联对象类型误并成同一概念。
    const shared = [...leftCore].filter((char) => rightCore.includes(char)).length;
    const similarity = 1 - levenshtein(leftCore, rightCore) / Math.max(leftCore.length, rightCore.length, 1);
    if (overlap >= 0.75 && shared >= 2 && similarity >= 0.6) {
      return { score: 0.66, reason: `属性重合 ${Math.round(overlap * 100)}%、名称部分相似` };
    }
    return { score: 0, reason: "" };
  }

  const distance = levenshtein(leftCore, rightCore);
  const similarity = 1 - distance / Math.max(leftCore.length, rightCore.length, 1);
  if (Math.min(leftCore.length, rightCore.length) >= 2 && similarity >= 0.7) {
    return { score: 0.62, reason: "名称拼写相近" };
  }

  return { score: 0, reason: "" };
};

const pickCanonical = (members: IrObjectType[]): IrObjectType => {
  const families = members
    .map((member) => ({ member, family: familyOf(member.name) }))
    .filter((entry) => entry.family !== undefined);
  const ranked = families
    .map((entry) => {
      const family = entry.family as string[];
      const familyIndex = family.findIndex((item) => {
        const target = stripSuffix(item);
        const core = stripSuffix(entry.member.name);
        return target === core || target.includes(core) || core.includes(target);
      });
      return { member: entry.member, rank: familyIndex < 0 ? 99 : familyIndex };
    })
    .sort((left, right) => left.rank - right.rank);
  if (ranked.length > 0 && ranked[0].rank < 99) {
    return ranked[0].member;
  }
  return [...members].sort((left, right) => {
    if (right.properties.length !== left.properties.length) {
      return right.properties.length - left.properties.length;
    }
    return left.name.length - right.name.length;
  })[0];
};

/**
 * 在草案里寻找"同一概念、多个叫法"的对象类型。
 * 纯规则实现（词典 + 归一化 + 来源表 + 属性重合 + 编辑距离），不依赖模型，结果可解释。
 */
export function findSynonymGroups(ir: OntologyIr): SynonymGroup[] {
  const objects = ir.objectTypes ?? [];
  if (objects.length < 2) {
    return [];
  }

  const pairs: ScoredPair[] = [];
  for (let i = 0; i < objects.length; i += 1) {
    for (let j = i + 1; j < objects.length; j += 1) {
      const verdict = compareObjects(objects[i], objects[j]);
      if (verdict.score >= PAIR_THRESHOLD) {
        pairs.push({ left: objects[i], right: objects[j], score: verdict.score, reason: verdict.reason });
      }
    }
  }
  if (pairs.length === 0) {
    return [];
  }

  const parent = new Map<string, string>();
  const find = (id: string): string => {
    let node = parent.get(id) ?? id;
    while (node !== (parent.get(node) ?? node)) {
      const next = parent.get(node) ?? node;
      parent.set(node, next);
      node = next;
    }
    return node;
  };
  const union = (left: string, right: string): void => {
    const leftRoot = find(left);
    const rightRoot = find(right);
    if (leftRoot !== rightRoot) {
      parent.set(leftRoot, rightRoot);
    }
  };

  // 只有强证据（同义词族/同来源表/同名）参与传递闭包；中等证据（名称包含、拼写相近、
  // 属性+名称部分相似）只允许"两两成组"，否则 A~B、B~C 会把语义不同的 A、C 连成一团。
  const strongPairs = pairs.filter((pair) => pair.score >= 0.85);
  const weakPairs = pairs.filter((pair) => pair.score < 0.85);

  for (const pair of strongPairs) {
    union(pair.left.id, pair.right.id);
  }

  const clusters = new Map<string, IrObjectType[]>();
  for (const object of objects) {
    const root = find(object.id);
    const bucket = clusters.get(root) ?? [];
    bucket.push(object);
    clusters.set(root, bucket);
  }

  const buildGroup = (bucket: IrObjectType[]): SynonymGroup => {
    const canonical = pickCanonical(bucket);
    const members: SynonymMember[] = bucket
      .filter((member) => member.id !== canonical.id)
      .map((member) => {
        const best = bucket
          .filter((other) => other.id !== member.id)
          .map((other) => ({ other, ...compareObjects(member, other) }))
          .sort((left, right) => right.score - left.score)[0];
        return {
          objectId: member.id,
          name: member.name,
          reason: best?.reason ?? "名称相近",
        };
      });
    const scores = members.map((member) => {
      const target = bucket.find((item) => item.id === member.objectId);
      return target ? compareObjects(target, canonical).score : 0;
    });
    const topScore = scores.length > 0 ? Math.max(...scores) : PAIR_THRESHOLD;
    return {
      id: `syn_${canonical.id}`,
      canonicalId: canonical.id,
      canonicalName: canonical.name,
      members: [{ objectId: canonical.id, name: canonical.name, reason: "保留为主对象" }, ...members],
      confidence: topScore >= 0.85 ? "high" : topScore >= 0.7 ? "medium" : "low",
    };
  };

  const groups: SynonymGroup[] = [];
  for (const bucket of clusters.values()) {
    if (bucket.length >= 2) {
      groups.push(buildGroup(bucket));
    }
  }

  const grouped = new Set(groups.flatMap((group) => group.members.map((member) => member.objectId)));
  for (const pair of weakPairs) {
    if (grouped.has(pair.left.id) || grouped.has(pair.right.id)) {
      continue;
    }
    const group = buildGroup([pair.left, pair.right]);
    groups.push(group);
    grouped.add(pair.left.id);
    grouped.add(pair.right.id);
  }

  return groups.sort((left, right) => right.members.length - left.members.length).slice(0, MAX_GROUPS);
}

const mergeProperties = (canonical: IrObjectType, others: IrObjectType[]): IrProperty[] => {
  const merged = [...canonical.properties];
  const seen = new Set(merged.map((property) => normalizeName(property.name)));
  for (const other of others) {
    for (const property of other.properties) {
      const key = normalizeName(property.name);
      if (!seen.has(key)) {
        merged.push(property);
        seen.add(key);
      }
    }
  }
  return merged;
};

/**
 * 按给定的合并方案把同义对象合并到主对象，并同步修正关系端点、行动绑定、概念分组。
 * 返回新的 IR（不修改入参）。关系在端点合并后可能出现自环或重复，这里一并清理。
 */
export function mergeSynonymGroups(ir: OntologyIr, merges: SynonymMerge[]): OntologyIr {
  const objectIds = new Set((ir.objectTypes ?? []).map((object) => object.id));
  const mapping = new Map<string, string>();
  for (const merge of merges) {
    if (!objectIds.has(merge.canonicalId) || merge.objectIds.length < 2) {
      continue;
    }
    for (const id of merge.objectIds) {
      if (id !== merge.canonicalId && objectIds.has(id)) {
        mapping.set(id, merge.canonicalId);
      }
    }
  }
  if (mapping.size === 0) {
    return ir;
  }

  const remap = (id: string): string => mapping.get(id) ?? id;

  const objectTypes: IrObjectType[] = [];
  for (const object of ir.objectTypes ?? []) {
    if (mapping.has(object.id)) {
      continue;
    }
    const absorbed = (ir.objectTypes ?? []).filter((other) => mapping.get(other.id) === object.id);
    const properties = mergeProperties(object, absorbed);
    const propertyNames = new Set(properties.map((property) => property.name));
    const primaryKey = object.primaryKey && propertyNames.has(object.primaryKey) ? object.primaryKey : undefined;
    const displayKey = object.displayKey && propertyNames.has(object.displayKey) ? object.displayKey : undefined;
    objectTypes.push({ ...object, properties, ...(primaryKey ? { primaryKey } : {}), ...(displayKey ? { displayKey } : {}) });
  }

  const relationKeys = new Set<string>();
  const relations: IrRelation[] = [];
  for (const relation of ir.relations ?? []) {
    const source = remap(relation.source);
    const target = remap(relation.target);
    if (source === target) {
      continue;
    }
    const key = `${source}|${target}|${normalizeName(relation.name)}`;
    if (relationKeys.has(key)) {
      continue;
    }
    relationKeys.add(key);
    relations.push({ ...relation, source, target });
  }

  const actionTypes = (ir.actionTypes ?? []).map((action) => ({ ...action, boundObject: remap(action.boundObject) }));

  const conceptGroups = (ir.conceptGroups ?? []).map((group) => ({
    ...group,
    objectTypes: Array.from(new Set(group.objectTypes.map(remap))),
  }));

  return {
    ...ir,
    objectTypes,
    relations,
    actionTypes,
    conceptGroups,
  };
}
