import { describe, expect, it } from "vitest";

import { checkAndRepairIr } from "../ir-check.js";
import type { OntologyIr } from "../types/ir.js";

const property = (name: string) => ({ name, displayName: name, type: "string" as const });

const baseIr = (): OntologyIr => ({
  networkId: "navy",
  networkName: "海军知识网络",
  objectTypes: [
    { id: "fleet", name: "舰队", properties: [property("id"), property("name")] },
    { id: "naval_port", name: "军港", properties: [property("id"), property("name")] },
  ],
  relations: [
    { id: "rel_dock", name: "停靠", source: "fleet", target: "naval_port" },
  ],
});

describe("checkAndRepairIr：同名对象合并", () => {
  it("把被合并对象 id 的关系改到保留对象上，而不是删掉关系", () => {
    const input = baseIr();
    input.objectTypes.push({
      id: "fleet_2",
      name: "舰队",
      properties: [property("id"), property("fleet_type")],
    });
    input.relations.push({ id: "rel_supply", name: "补给", source: "fleet_2", target: "naval_port" });

    const result = checkAndRepairIr(input);

    expect(result.ir.objectTypes).toHaveLength(2);
    expect(result.ir.objectTypes.find((item) => item.id === "fleet")?.properties).toEqual(
      expect.arrayContaining([expect.objectContaining({ name: "fleet_type" })]),
    );
    const supply = result.ir.relations.find((item) => item.id === "rel_supply");
    expect(supply).toBeDefined();
    expect(supply?.source).toBe("fleet");
    expect(supply?.target).toBe("naval_port");
    expect(result.issues.some((issue) => issue.code === "object_duplicated")).toBe(true);
    expect(result.issues.some((issue) => issue.code === "relation_endpoint_missing")).toBe(false);
  });

  it("关系端点用中文对象名而不是 id 时，也能解析到对象上", () => {
    const input = baseIr();
    input.relations = [{ id: "rel_dock", name: "停靠", source: "舰队", target: "军港" }];

    const result = checkAndRepairIr(input);

    expect(result.ir.relations).toHaveLength(1);
    expect(result.ir.relations[0].source).toBe("fleet");
    expect(result.ir.relations[0].target).toBe("naval_port");
  });
});
