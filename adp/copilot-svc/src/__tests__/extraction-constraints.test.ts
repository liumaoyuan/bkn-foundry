import { describe, expect, it } from "vitest";

import {
  applyExtractionConstraints,
  buildConstraintHint,
  readExtractionConstraints,
} from "../extraction-constraints.js";
import type { OntologyIr } from "../types/ir.js";

function buildIr(objectTypes: OntologyIr["objectTypes"], relations: OntologyIr["relations"] = []): OntologyIr {
  return {
    networkId: "kn_constraints",
    networkName: "约束测试网络",
    objectTypes,
    relations,
  };
}

function object(id: string, name: string, propertyCount: number, sourceTable?: string) {
  return {
    id,
    name,
    sourceTable,
    properties: Array.from({ length: propertyCount }, (_, index) => ({
      name: `${id}_p${index}`,
      type: "string" as const,
    })),
  };
}

describe("readExtractionConstraints", () => {
  it("defaults to the concise preset", () => {
    const constraints = readExtractionConstraints(undefined);
    expect(constraints.preset).toBe("concise");
    expect(constraints.targetObjects).toEqual({ min: 4, max: 6 });
    expect(constraints.granularity.attributesAsProperties).toBe(true);
  });

  it("uses preset ranges", () => {
    expect(readExtractionConstraints({ preset: "standard" }).targetObjects).toEqual({ min: 8, max: 12 });
    expect(readExtractionConstraints({ preset: "detailed" }).targetObjects).toEqual({ min: 12, max: 20 });
  });

  it("normalizes custom ranges and unknown values", () => {
    const constraints = readExtractionConstraints({
      preset: "custom",
      targetObjects: { min: 9, max: 3 },
      maxPropertiesPerObject: 0,
      granularity: { mergeSynonyms: false },
    });
    expect(constraints.targetObjects).toEqual({ min: 9, max: 9 });
    expect(constraints.maxPropertiesPerObject).toBe(1);
    expect(constraints.granularity.mergeSynonyms).toBe(false);
    expect(readExtractionConstraints({ preset: "unknown" }).preset).toBe("concise");
  });
});

describe("buildConstraintHint", () => {
  it("mentions the target size and granularity rules", () => {
    const hint = buildConstraintHint(readExtractionConstraints({ preset: "concise" }));
    expect(hint).toContain("目标对象数 4–6 个");
    expect(hint).toContain("学历");
    expect(hint).toContain("纯关联表");
  });
});

describe("applyExtractionConstraints", () => {
  it("demotes same-table objects into properties and remaps relations", () => {
    const ir = buildIr(
      [object("device", "设备", 3, "t_navy"), object("education", "学历", 1, "t_navy")],
      [
        { id: "r1", name: "拥有学历", source: "device", target: "education" },
        { id: "r2", name: "自引用", source: "education", target: "education" },
      ],
    );
    const { ir: applied, summary } = applyExtractionConstraints(ir, readExtractionConstraints({ preset: "concise" }));
    expect(applied.objectTypes).toHaveLength(1);
    expect(applied.objectTypes[0].properties.some((property) => property.displayName === "学历")).toBe(true);
    expect(applied.relations).toHaveLength(0);
    expect(summary.demotedObjects.map((item) => item.name)).toContain("学历");
  });

  it("merges objects beyond the target size", () => {
    const objects = Array.from({ length: 8 }, (_, index) =>
      object(`obj_${index}`, `对象${index}`, 3, `t_${index}`),
    );
    const relations = objects.slice(1).map((item, index) => ({
      id: `r_${index}`,
      name: "关联",
      source: "obj_0",
      target: item.id,
    }));
    const { ir: applied } = applyExtractionConstraints(
      buildIr(objects, relations),
      readExtractionConstraints({ preset: "concise" }),
    );
    expect(applied.objectTypes.length).toBeLessThanOrEqual(6);
    expect(applied.objectTypes.length).toBeGreaterThanOrEqual(4);
  });

  it("drops isolated objects with few properties", () => {
    const objects = [
      object("device", "设备", 6, "t_device"),
      object("fault", "故障", 6, "t_fault"),
      object("work_order", "维修工单", 6, "t_work_order"),
      object("component", "部件", 6, "t_component"),
      object("spare", "备件", 6, "t_spare"),
      object("orphan", "孤立项", 1, "t_orphan"),
    ];
    const relations = [
      { id: "r1", name: "包含部件", source: "device", target: "component" },
      { id: "r2", name: "发生故障", source: "component", target: "fault" },
      { id: "r3", name: "生成工单", source: "fault", target: "work_order" },
      { id: "r4", name: "消耗备件", source: "work_order", target: "spare" },
    ];
    const { ir: applied, summary } = applyExtractionConstraints(
      buildIr(objects, relations),
      readExtractionConstraints({ preset: "concise" }),
    );
    expect(applied.objectTypes.length).toBe(5);
    expect(summary.droppedObjects).toContain("孤立项");
  });
});
