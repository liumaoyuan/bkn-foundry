import type { OntologyIr } from "./types/ir.js";

export type AuditVerdict = "fine" | "too-fine" | "too-coarse";

export type AuditMetrics = {
  objects: number;
  properties: number;
  relations: number;
  actions: number;
  risks: number;
  propertiesPerObject: number;
  singlePropertyObjects: number;
  singlePropertyRatio: number;
  fieldLeakObjects: number;
  fieldLeakRatio: number;
  isolatedObjects: number;
  isolatedRatio: number;
  objectsPerTable: number | null;
  relationsPerObject: number;
};

export type AuditSuggestion = {
  action: "demote" | "merge" | "add-relation";
  objectIds: string[];
  reason: string;
};

export type AuditResult = {
  verdict: AuditVerdict;
  metrics: AuditMetrics;
  reasons: string[];
  suggestions: AuditSuggestion[];
};

const FIELD_LIKE = /(学历|经历|职称|备注|状态|编号|日期|时间|数量|地址|电话|邮箱|名称|类型|描述|说明)/;
const NUMBER = (value: number) => Math.round(value * 100) / 100;

/** 结构自检：不依赖用户约束，用确定性指标判断粒度是否合理。 */
export function auditIr(ir: OntologyIr): AuditResult {
  const objects = ir.objectTypes.length;
  const properties = ir.objectTypes.reduce((total, object) => total + object.properties.length, 0);
  const relations = ir.relations.length;
  const singlePropertyObjects = ir.objectTypes.filter((object) => object.properties.length <= 2).length;
  const connected = new Set<string>();
  for (const relation of ir.relations) {
    connected.add(relation.source);
    connected.add(relation.target);
  }
  const isolatedObjects = ir.objectTypes.filter((object) => !connected.has(object.id)).length;
  const propertyNames = new Set(
    ir.objectTypes.flatMap((object) => object.properties.map((property) => property.name.toLowerCase())),
  );
  const leakObjects = ir.objectTypes.filter((object) => {
    if (object.properties.length > 3) return false;
    const name = object.name.toLowerCase();
    return (
      FIELD_LIKE.test(object.name) ||
      propertyNames.has(name) ||
      object.properties.some((property) => property.name.toLowerCase() === name || property.displayName === object.name)
    );
  });
  const tableObjects = ir.objectTypes.filter((object) => Boolean(object.sourceTable)).length;
  const metrics: AuditMetrics = {
    objects,
    properties,
    relations,
    actions: (ir.actionTypes ?? []).length,
    risks: (ir.riskTypes ?? []).length,
    propertiesPerObject: objects > 0 ? NUMBER(properties / objects) : 0,
    singlePropertyObjects,
    singlePropertyRatio: objects > 0 ? NUMBER(singlePropertyObjects / objects) : 0,
    fieldLeakObjects: leakObjects.length,
    fieldLeakRatio: objects > 0 ? NUMBER(leakObjects.length / objects) : 0,
    isolatedObjects,
    isolatedRatio: objects > 0 ? NUMBER(isolatedObjects / objects) : 0,
    objectsPerTable: tableObjects > 0 ? NUMBER(objects / tableObjects) : null,
    relationsPerObject: objects > 0 ? NUMBER(relations / objects) : 0,
  };

  const reasons: string[] = [];
  const suggestions: AuditSuggestion[] = [];
  let verdict: AuditVerdict = "fine";

  const tooFine =
    objects >= 6 &&
    (metrics.propertiesPerObject < 2.5 ||
      metrics.singlePropertyRatio > 0.25 ||
      metrics.fieldLeakRatio > 0.1 ||
      (metrics.objectsPerTable !== null && metrics.objectsPerTable > 1.5));
  const tooCoarse = objects > 0 && (objects < 3 || (metrics.relationsPerObject < 0.5 && objects >= 4));

  if (tooFine) {
    verdict = "too-fine";
    if (metrics.propertiesPerObject < 2.5) {
      reasons.push(`属性/对象比仅 ${metrics.propertiesPerObject}（< 2.5），对象普遍偏「瘦」`);
    }
    if (metrics.singlePropertyRatio > 0.25) {
      reasons.push(`${singlePropertyObjects}/${objects} 个对象只有 1–2 个属性`);
    }
    if (metrics.fieldLeakRatio > 0.1) {
      reasons.push(`疑似字段泄漏 ${leakObjects.length} 个：${leakObjects.slice(0, 4).map((object) => object.name).join("、")}`);
    }
    if (metrics.objectsPerTable !== null && metrics.objectsPerTable > 1.5) {
      reasons.push(`对象/来源表比 ${metrics.objectsPerTable}（> 1.5），可能把表结构拆得过细`);
    }
    if (leakObjects.length > 0) {
      suggestions.push({
        action: "demote",
        objectIds: leakObjects.slice(0, 8).map((object) => object.id),
        reason: "这些对象更像字段（名称与字段/常见属性语义一致），建议降为属性",
      });
    }
    const thin = ir.objectTypes.filter((object) => object.properties.length <= 2 && !leakObjects.includes(object));
    if (thin.length > 1) {
      suggestions.push({
        action: "merge",
        objectIds: thin.slice(0, 8).map((object) => object.id),
        reason: "属性很少且缺少独立业务含义的对象，建议合并到相邻对象",
      });
    }
    if (isolatedObjects > 0) {
      const isolated = ir.objectTypes.filter((object) => !connected.has(object.id));
      suggestions.push({
        action: "merge",
        objectIds: isolated.slice(0, 8).map((object) => object.id),
        reason: "这些对象没有任何关系，可能应作为属性或补充关系",
      });
    }
  } else if (tooCoarse) {
    verdict = "too-coarse";
    if (objects < 3) reasons.push(`只有 ${objects} 个对象，可能漏掉了业务实体`);
    if (metrics.relationsPerObject < 0.5) reasons.push(`关系/对象比 ${metrics.relationsPerObject}（< 0.5），结构可能过于扁平`);
    suggestions.push({
      action: "add-relation",
      objectIds: ir.objectTypes.map((object) => object.id),
      reason: "对象之间关系偏少，建议补充业务关系或拆分过大的对象",
    });
  } else if (objects >= 6 && metrics.isolatedRatio > 0.3) {
    reasons.push(`${isolatedObjects}/${objects} 个对象没有关系，建议补充关系`);
    const isolated = ir.objectTypes.filter((object) => !connected.has(object.id));
    suggestions.push({
      action: "add-relation",
      objectIds: isolated.slice(0, 8).map((object) => object.id),
      reason: "孤立对象较多，建议补充业务关系或合并为属性",
    });
  }

  return { verdict, metrics, reasons, suggestions };
}
