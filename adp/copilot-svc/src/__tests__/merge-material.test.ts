/**
 * Copyright (c) 2026 OpenBKN
 * SPDX-License-Identifier: OpenBKN
 * Licensed under the OpenBKN License.
 */

import { describe, expect, it } from "vitest";

import { mergeIrMaterial } from "../merge-material.js";
import type { OntologyIr } from "../types/ir.js";

const base: OntologyIr = {
  networkId: "kn_demo",
  networkName: "设备运维网络",
  objectTypes: [
    {
      id: "device",
      name: "设备",
      properties: [
        { name: "equipment_id", displayName: "设备编号（人工改）", type: "string" },
        { name: "status", type: "string" },
      ],
      primaryKey: "equipment_id",
    },
    { id: "fault", name: "故障", properties: [{ name: "fault_code", type: "string" }] },
  ],
  relations: [{ id: "r1", name: "设备发生故障", source: "device", target: "fault" }],
  actionTypes: [
    { id: "a1", name: "报修", actionType: "add", boundObject: "fault" },
  ],
  riskTypes: [{ id: "risk1", name: "故障超时未处理", policies: ["超时升级"] }],
  conceptGroups: [{ id: "cg1", name: "设备域", objectTypes: ["device"] }],
};

const incoming: OntologyIr = {
  networkId: "kn_material",
  networkName: "新材料网络",
  objectTypes: [
    {
      id: "device_new",
      name: "设备",
      properties: [
        { name: "equipment_id", displayName: "设备编号（模型）", type: "string" },
        { name: "workshop", displayName: "车间", type: "string" },
      ],
    },
    { id: "component", name: "部件", properties: [{ name: "component_id", type: "string" }] },
  ],
  relations: [
    { id: "nr1", name: "设备发生故障", source: "device_new", target: "fault" },
    { id: "nr2", name: "设备包含部件", source: "device_new", target: "component" },
  ],
  actionTypes: [
    { id: "na1", name: "报修", actionType: "add", boundObject: "fault" },
    { id: "na2", name: "更换部件", actionType: "modify", boundObject: "component" },
  ],
  riskTypes: [
    { id: "nrk1", name: "故障超时未处理", policies: ["模型策略"] },
    { id: "nrk2", name: "备件不足", policies: ["库存预警"] },
  ],
  conceptGroups: [{ id: "ncg", name: "设备域", objectTypes: ["device_new", "component"] }],
};

describe("mergeIrMaterial", () => {
  it("adds new objects and keeps manual edits on existing ones", () => {
    const { ir, summary } = mergeIrMaterial(base, incoming);

    expect(summary.addedObjects).toBe(1);
    expect(summary.addedProperties).toBe(1);
    expect(summary.updatedObjects).toBe(1);
    expect(ir.objectTypes.map((object) => object.id)).toEqual(["device", "fault", "component"]);

    const device = ir.objectTypes.find((object) => object.id === "device");
    expect(device?.primaryKey).toBe("equipment_id");
    // 人工改过的显示名保留，模型给的显示名不覆盖
    expect(device?.properties[0]).toMatchObject({
      name: "equipment_id",
      displayName: "设备编号（人工改）",
    });
    expect(device?.properties.map((property) => property.name)).toContain("workshop");
  });

  it("remaps relation endpoints, skips duplicates and self loops", () => {
    const { ir, summary } = mergeIrMaterial(
      { ...base, relations: [] },
      {
        ...incoming,
        relations: [
          { id: "x1", name: "设备包含部件", source: "device_new", target: "component" },
          { id: "x2", name: "自环", source: "device_new", target: "device" },
        ],
      },
    );

    expect(summary.addedRelations).toBe(1);
    expect(ir.relations).toEqual([
      expect.objectContaining({ name: "设备包含部件", source: "device", target: "component" }),
    ]);
  });

  it("dedupes actions and risks by name", () => {
    const { ir, summary } = mergeIrMaterial(base, incoming);

    expect(summary.addedActions).toBe(1);
    expect(summary.addedRisks).toBe(1);
    expect(ir.actionTypes?.map((action) => action.name)).toEqual(["报修", "更换部件"]);
    expect(ir.riskTypes?.map((risk) => risk.name)).toEqual(["故障超时未处理", "备件不足"]);
    // 已有风险保留原有策略，不被模型覆盖
    expect(ir.riskTypes?.[0].policies).toEqual(["超时升级"]);
  });

  it("unions concept groups and keeps the existing network meta", () => {
    const { ir, summary } = mergeIrMaterial(base, incoming);

    expect(summary.addedConceptGroups).toBe(0);
    expect(ir.networkId).toBe("kn_demo");
    expect(ir.networkName).toBe("设备运维网络");
    expect(ir.conceptGroups?.[0].objectTypes).toEqual(["device", "component"]);
  });

  it("returns the base IR unchanged when material adds nothing", () => {
    const { ir, summary } = mergeIrMaterial(base, {
      ...base,
      networkId: "other",
      networkName: "other",
    });

    expect(summary).toMatchObject({
      addedObjects: 0,
      addedRelations: 0,
      addedActions: 0,
      addedRisks: 0,
    });
    expect(ir.objectTypes).toHaveLength(2);
  });
});
