import { describe, expect, it } from "vitest";

import { normalizeObjectName, mergeSynonymObjects } from "../synonym-merge.js";
import type { OntologyIr } from "../types/ir.js";

function ir(partial: Partial<OntologyIr>): OntologyIr {
  return {
    networkId: "kn_test",
    networkName: "测试网络",
    objectTypes: [],
    relations: [],
    ...partial,
  };
}

describe("normalizeObjectName", () => {
  it("lowercases, removes separators and trailing table words", () => {
    expect(normalizeObjectName(" 设备 台账 ")).toBe("设备台账");
    expect(normalizeObjectName("设备_数据表")).toBe("设备");
    expect(normalizeObjectName("Fault-Record")).toBe("faultrecord");
  });
});

describe("mergeSynonymObjects", () => {
  it("merges exactly equal normalized names and keeps the richer object", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "device", name: "设备", properties: [{ name: "code", type: "string" }] },
          { id: "device2", name: " 设备 ", properties: [{ name: "name", type: "string" }] },
        ],
      }),
    );
    expect(result.decisions).toHaveLength(1);
    expect(result.decisions[0].reason).toBe("name-equal");
    expect(result.ir.objectTypes).toHaveLength(1);
    expect(result.ir.objectTypes[0].properties.map((item) => item.name).sort()).toEqual(["code", "name"]);
  });

  it("merges contained names and remaps relation endpoints", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "device", name: "设备", properties: [], sourceTable: "t_equip" },
          { id: "machine", name: "机械设备", properties: [] },
          { id: "fault", name: "故障", properties: [] },
        ],
        relations: [{ id: "r1", name: "发生", source: "machine", target: "fault" }],
      }),
    );
    expect(result.decisions).toHaveLength(1);
    expect(result.decisions[0].reason).toBe("name-contained");
    // canonical prefers the object with more properties, then the shorter name.
    expect(result.decisions[0].canonicalId).toBe("device");
    expect(result.ir.relations[0].source).toBe("device");
  });

  it("does not merge qualifier-suffixed concepts", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "status", name: "状态", properties: [] },
          { id: "run", name: "运行状态", properties: [] },
        ],
      }),
    );
    expect(result.decisions).toHaveLength(0);
    expect(result.ir.objectTypes).toHaveLength(2);
  });

  it("does not merge when the short name covers less than half of the long one", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "order", name: "工单", properties: [] },
          { id: "work", name: "维修工单记录", properties: [] },
        ],
      }),
    );
    expect(result.decisions).toHaveLength(0);
  });

  it("drops relations that collapse into a self loop", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "device", name: "设备", properties: [] },
          { id: "device2", name: "设备", properties: [] },
        ],
        relations: [{ id: "r", name: "包含", source: "device", target: "device2" }],
      }),
    );
    expect(result.droppedSelfRelations).toBe(1);
    expect(result.ir.relations).toHaveLength(0);
  });

  it("remaps action bound objects and concept groups", () => {
    const result = mergeSynonymObjects(
      ir({
        objectTypes: [
          { id: "device", name: "设备", properties: [] },
          { id: "machine", name: "机械设备", properties: [] },
        ],
        actionTypes: [{ id: "a1", name: "报修", boundObject: "machine", actionType: "add" }],
        conceptGroups: [{ id: "cg", name: "运维", objectTypes: ["machine"] }],
      }),
    );
    expect(result.ir.actionTypes?.[0].boundObject).toBe("device");
    expect(result.ir.conceptGroups?.[0].objectTypes).toEqual(["device"]);
  });

  it("returns the same ir when there is nothing to merge", () => {
    const input = ir({ objectTypes: [{ id: "device", name: "设备", properties: [] }] });
    const result = mergeSynonymObjects(input);
    expect(result.decisions).toHaveLength(0);
    expect(result.ir).toBe(input);
  });
});
