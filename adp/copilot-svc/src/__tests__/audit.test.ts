import { describe, expect, it } from "vitest";

import { auditIr } from "../audit.js";
import type { OntologyIr } from "../types/ir.js";

function buildIr(overrides: Partial<OntologyIr> = {}): OntologyIr {
  return {
    networkId: "kn_audit",
    networkName: "审计测试网络",
    objectTypes: [],
    relations: [],
    ...overrides,
  };
}

function object(id: string, name: string, properties: number, sourceTable?: string) {
  return {
    id,
    name,
    sourceTable,
    properties: Array.from({ length: properties }, (_, index) => ({
      name: `${id}_p${index}`,
      displayName: `${name}属性${index}`,
      type: "string" as const,
    })),
  };
}

describe("auditIr", () => {
  it("returns fine for a balanced ontology", () => {
    const ir = buildIr({
      objectTypes: [
        object("device", "设备", 6, "t_device"),
        object("fault", "故障", 5, "t_fault"),
        object("work_order", "维修工单", 5, "t_work_order"),
        object("component", "部件", 4, "t_component"),
      ],
      relations: [
        { id: "r1", name: "包含部件", source: "device", target: "component" },
        { id: "r2", name: "发生故障", source: "component", target: "fault" },
        { id: "r3", name: "生成工单", source: "fault", target: "work_order" },
      ],
    });
    const audit = auditIr(ir);
    expect(audit.verdict).toBe("fine");
    expect(audit.metrics.objects).toBe(4);
    expect(audit.metrics.propertiesPerObject).toBeGreaterThan(4);
  });

  it("flags too-fine drafts with leaked field-like objects", () => {
    const ir = buildIr({
      objectTypes: [
        object("device", "设备", 8, "t_device"),
        object("education", "学历", 1, "t_device"),
        object("experience", "经历", 1, "t_device"),
        object("title", "职称", 1, "t_device"),
        object("remark", "备注", 1, "t_device"),
        object("status", "状态", 1, "t_device"),
      ],
      relations: [{ id: "r1", name: "包含", source: "device", target: "education" }],
    });
    const audit = auditIr(ir);
    expect(audit.verdict).toBe("too-fine");
    expect(audit.metrics.fieldLeakObjects).toBeGreaterThanOrEqual(4);
    expect(audit.reasons.length).toBeGreaterThan(0);
    expect(audit.suggestions.some((item) => item.action === "demote")).toBe(true);
  });

  it("flags too-coarse drafts", () => {
    const ir = buildIr({
      objectTypes: [object("all", "业务对象", 3, "t_main")],
    });
    const audit = auditIr(ir);
    expect(audit.verdict).toBe("too-coarse");
    expect(audit.suggestions[0].action).toBe("add-relation");
  });

  it("does not crash on an empty draft", () => {
    const audit = auditIr(buildIr());
    expect(audit.metrics.objects).toBe(0);
    expect(audit.metrics.propertiesPerObject).toBe(0);
    expect(audit.verdict).toBe("fine");
  });

  it("reports isolated objects", () => {
    const ir = buildIr({
      objectTypes: [
        object("device", "设备", 6, "t_device"),
        object("fault", "故障", 6, "t_fault"),
        object("work_order", "维修工单", 6, "t_work_order"),
        object("component", "部件", 6, "t_component"),
        object("orphan", "孤立对象", 4, "t_orphan"),
      ],
      relations: [
        { id: "r1", name: "包含部件", source: "device", target: "component" },
        { id: "r2", name: "发生故障", source: "component", target: "fault" },
        { id: "r3", name: "生成工单", source: "fault", target: "work_order" },
      ],
    });
    const audit = auditIr(ir);
    expect(audit.metrics.isolatedObjects).toBe(1);
    expect(audit.metrics.isolatedRatio).toBeCloseTo(0.2, 2);
  });
});
