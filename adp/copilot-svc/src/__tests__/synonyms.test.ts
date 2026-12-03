/**
 * Copyright (c) 2026 OpenBKN
 * SPDX-License-Identifier: LicenseRef-OpenBKN
 * Licensed under the OpenBKN License, a modified Apache 2.0 with Additional
 * Conditions. See LICENSE for the full text.
 */

import { describe, expect, it } from "vitest";

import { findSynonymGroups, mergeSynonymGroups } from "../synonyms.js";
import type { OntologyIr } from "../types/ir.js";

const ir = (objectTypes: OntologyIr["objectTypes"], relations: OntologyIr["relations"] = []): OntologyIr => ({
  networkId: "kn_demo",
  networkName: "演示网络",
  objectTypes,
  relations,
});

describe("findSynonymGroups", () => {
  it("groups objects from the same synonym family", () => {
    const groups = findSynonymGroups(
      ir([
        { id: "device", name: "设备", properties: [{ name: "id", type: "string" }] },
        { id: "equipment", name: "装备", properties: [{ name: "code", type: "string" }] },
      ]),
    );

    expect(groups).toHaveLength(1);
    expect(groups[0].canonicalName).toBe("设备");
    expect(groups[0].confidence).toBe("high");
    expect(groups[0].members.map((member) => member.name)).toContain("装备");
  });

  it("treats a generic suffix as the same concept", () => {
    const groups = findSynonymGroups(
      ir([
        { id: "device", name: "设备", properties: [] },
        { id: "device_ledger", name: "设备台账", properties: [] },
      ]),
    );

    expect(groups).toHaveLength(1);
    expect(groups[0].canonicalId).toBe("device");
  });

  it("does not merge distinct objects that merely share attributes", () => {
    const shared = [
      { name: "code", type: "string" as const },
      { name: "name", type: "string" as const },
      { name: "remark", type: "string" as const },
      { name: "created_at", type: "datetime" as const },
    ];
    const groups = findSynonymGroups(
      ir([
        { id: "device", name: "设备", properties: shared },
        { id: "component", name: "部件", properties: [...shared, { name: "device_id", type: "string" }] },
        { id: "work_order", name: "维修工单", properties: [...shared, { name: "status", type: "string" }] },
        { id: "person", name: "维修人员", properties: [...shared, { name: "phone", type: "string" }] },
      ]),
    );

    expect(groups).toHaveLength(0);
  });

  it("groups objects that share the same source table", () => {
    const groups = findSynonymGroups(
      ir([
        { id: "check_equip", name: "巡检设备", properties: [], sourceTable: "t_equip" },
        { id: "spot_equip", name: "点检设备", properties: [], sourceTable: "t_equip" },
      ]),
    );

    expect(groups).toHaveLength(1);
    expect(groups[0].members).toHaveLength(2);
  });

  it("keeps unrelated objects apart", () => {
    const groups = findSynonymGroups(
      ir([
        { id: "device", name: "设备", properties: [{ name: "id", type: "string" }] },
        { id: "work_order", name: "工单", properties: [{ name: "status", type: "string" }] },
      ]),
    );

    expect(groups).toHaveLength(0);
  });
});

describe("mergeSynonymGroups", () => {
  it("merges properties, rewires relations and drops duplicates", () => {
    const source = ir(
      [
        {
          id: "device",
          name: "设备",
          properties: [{ name: "equipment_id", type: "string" }],
          primaryKey: "equipment_id",
        },
        {
          id: "equipment",
          name: "装备",
          properties: [
            { name: "equipment_id", type: "string" },
            { name: "rated_power", type: "number" },
          ],
        },
        { id: "component", name: "部件", properties: [{ name: "component_id", type: "string" }] },
      ],
      [
        { id: "r1", name: "包含部件", source: "device", target: "component" },
        { id: "r2", name: "包含部件", source: "equipment", target: "component" },
        { id: "r3", name: "关联", source: "device", target: "equipment" },
      ],
    );
    source.actionTypes = [
      { id: "a1", name: "维修设备", actionType: "modify", boundObject: "equipment" },
    ];
    source.conceptGroups = [{ id: "cg", name: "设备域", objectTypes: ["device", "equipment"] }];

    const merged = mergeSynonymGroups(source, [{ objectIds: ["device", "equipment"], canonicalId: "device" }]);

    expect(merged.objectTypes.map((object) => object.id)).toEqual(["device", "component"]);
    const device = merged.objectTypes.find((object) => object.id === "device");
    expect(device?.properties.map((property) => property.name)).toEqual(["equipment_id", "rated_power"]);
    expect(device?.primaryKey).toBe("equipment_id");
    expect(merged.relations).toHaveLength(1);
    expect(merged.relations[0]).toMatchObject({ source: "device", target: "component" });
    expect(merged.actionTypes?.[0].boundObject).toBe("device");
    expect(merged.conceptGroups?.[0].objectTypes).toEqual(["device"]);
  });

  it("returns the original IR when the merge plan is empty", () => {
    const source = ir([{ id: "device", name: "设备", properties: [] }]);
    expect(mergeSynonymGroups(source, [])).toBe(source);
  });
});
