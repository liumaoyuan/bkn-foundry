/**
 * Copyright (c) 2026 OpenBKN
 * SPDX-License-Identifier: OpenBKN
 * Licensed under the OpenBKN License.
 */

import type {
  IrActionType,
  IrConceptGroup,
  IrObjectType,
  IrProperty,
  IrRelation,
  IrRiskType,
  OntologyIr,
} from "./types/ir.js";

export type MergeMaterialSummary = {
  addedObjects: number;
  updatedObjects: number;
  addedProperties: number;
  addedRelations: number;
  addedActions: number;
  addedRisks: number;
  addedConceptGroups: number;
};

export type MergeMaterialResult = {
  ir: OntologyIr;
  summary: MergeMaterialSummary;
};

const normalizeName = (name: string): string =>
  name
    .toLowerCase()
    .replace(/[\s\u3000]+/g, "")
    .replace(/[（）()【】[\]{}<>《》「」“”"'`,，.。:：;；!！?？、\-_/\\|]/g, "");

const propertyKey = (property: IrProperty): string => normalizeName(property.name);

const mergeProperties = (
  base: IrProperty[],
  incoming: IrProperty[],
): { properties: IrProperty[]; added: number } => {
  const seen = new Set(base.map(propertyKey));
  const merged = [...base];
  let added = 0;
  for (const property of incoming) {
    const key = propertyKey(property);
    if (seen.has(key)) {
      continue;
    }
    merged.push(property);
    seen.add(key);
    added += 1;
  }
  return { properties: merged, added };
};

/**
 * 把新材料生成的 IR 合并进现有草案。
 * 合并是「以现有草案为准」的：同名的对象/属性/关系保留用户已有的编辑（类型、显示名、主键、描述、证据），
 * 只补充材料里出现的新内容。这样人工改过的部分不会被覆盖。
 */
export function mergeIrMaterial(base: OntologyIr, incoming: OntologyIr): MergeMaterialResult {
  const summary: MergeMaterialSummary = {
    addedObjects: 0,
    updatedObjects: 0,
    addedProperties: 0,
    addedRelations: 0,
    addedActions: 0,
    addedRisks: 0,
    addedConceptGroups: 0,
  };

  const baseObjects = [...(base.objectTypes ?? [])];
  const byName = new Map(baseObjects.map((object) => [normalizeName(object.name), object]));
  const byId = new Map(baseObjects.map((object) => [object.id, object]));
  const idMapping = new Map<string, string>();

  for (const incomingObject of incoming.objectTypes ?? []) {
    const existing = byName.get(normalizeName(incomingObject.name)) ?? byId.get(incomingObject.id);
    if (!existing) {
      idMapping.set(incomingObject.id, incomingObject.id);
      baseObjects.push(incomingObject);
      summary.addedObjects += 1;
      continue;
    }
    idMapping.set(incomingObject.id, existing.id);
    const { properties, added } = mergeProperties(existing.properties, incomingObject.properties ?? []);
    if (added > 0) {
      const index = baseObjects.findIndex((object) => object.id === existing.id);
      baseObjects[index] = { ...existing, properties };
      summary.addedProperties += added;
      summary.updatedObjects += 1;
    }
  }

  const remap = (id: string): string => idMapping.get(id) ?? id;

  const relationKeys = new Set(
    (base.relations ?? []).map(
      (relation) => `${relation.source}|${relation.target}|${normalizeName(relation.name)}`,
    ),
  );
  const relations: IrRelation[] = [...(base.relations ?? [])];
  for (const incomingRelation of incoming.relations ?? []) {
    const source = remap(incomingRelation.source);
    const target = remap(incomingRelation.target);
    if (source === target) {
      continue;
    }
    const key = `${source}|${target}|${normalizeName(incomingRelation.name)}`;
    if (relationKeys.has(key)) {
      continue;
    }
    relationKeys.add(key);
    relations.push({ ...incomingRelation, source, target });
    summary.addedRelations += 1;
  }

  const actionKeys = new Set(
    (base.actionTypes ?? []).map(
      (action) => `${normalizeName(action.name)}|${action.boundObject}`,
    ),
  );
  const actionTypes: IrActionType[] = [...(base.actionTypes ?? [])];
  for (const incomingAction of incoming.actionTypes ?? []) {
    const boundObject = remap(incomingAction.boundObject);
    const key = `${normalizeName(incomingAction.name)}|${boundObject}`;
    if (actionKeys.has(key)) {
      continue;
    }
    actionKeys.add(key);
    actionTypes.push({ ...incomingAction, boundObject });
    summary.addedActions += 1;
  }

  const riskKeys = new Set((base.riskTypes ?? []).map((risk) => normalizeName(risk.name)));
  const riskTypes: IrRiskType[] = [...(base.riskTypes ?? [])];
  for (const incomingRisk of incoming.riskTypes ?? []) {
    const key = normalizeName(incomingRisk.name);
    if (riskKeys.has(key)) {
      continue;
    }
    riskKeys.add(key);
    riskTypes.push(incomingRisk);
    summary.addedRisks += 1;
  }

  const groupByName = new Map(
    (base.conceptGroups ?? []).map((group) => [normalizeName(group.name), { ...group }]),
  );
  for (const incomingGroup of incoming.conceptGroups ?? []) {
    const key = normalizeName(incomingGroup.name);
    const existing = groupByName.get(key);
    if (existing) {
      const objectTypes = Array.from(new Set(existing.objectTypes.map(remap)));
      const merged = Array.from(
        new Set([...objectTypes, ...incomingGroup.objectTypes.map(remap)]),
      );
      groupByName.set(key, { ...existing, objectTypes: merged });
    } else {
      const objectTypes = Array.from(new Set(incomingGroup.objectTypes.map(remap)));
      groupByName.set(key, { ...incomingGroup, objectTypes });
      summary.addedConceptGroups += 1;
    }
  }
  const conceptGroups: IrConceptGroup[] = Array.from(groupByName.values());

  return {
    ir: {
      ...base,
      objectTypes: baseObjects,
      relations,
      actionTypes,
      riskTypes,
      conceptGroups,
    },
    summary,
  };
}
