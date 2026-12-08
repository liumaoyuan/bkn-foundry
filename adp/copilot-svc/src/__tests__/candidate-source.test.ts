import { describe, expect, it, vi } from "vitest";

import {
  MAX_AUTO_CANDIDATES,
  candidatesFromIr,
  candidatesFromSchema,
  mergeCandidateLists,
  resolveTextCandidates,
  slugifyCandidate,
  toObjectCandidates,
} from "../candidate-source.js";
import type { Schema } from "../schema.js";
import type { OntologyIr } from "../types/ir.js";

const schema: Schema = {
  dialect: "mysql",
  hasComments: true,
  tables: [
    {
      name: "t_equip",
      comment: "设备台账",
      columns: [{ name: "equip_code", type: "varchar", comment: "设备编号", nullable: false }],
      foreignKeys: [],
    },
    {
      name: "t_work_order",
      comment: "维修工单",
      columns: [],
      foreignKeys: [],
    },
  ],
};

const ir: OntologyIr = {
  networkId: "kn",
  networkName: "网络",
  objectTypes: [
    { id: "device", name: "设备", properties: [] },
    { id: "fault", name: "故障", properties: [] },
  ],
  relations: [],
};

describe("slugifyCandidate", () => {
  it("normalizes labels into snake_case ids", () => {
    expect(slugifyCandidate("设备 台账")).toBe("设备_台账");
    expect(slugifyCandidate("Work-Order")).toBe("work_order");
    expect(slugifyCandidate("__x__")).toBe("x");
  });

  it("dedupes against used ids", () => {
    const used = new Set(["a"]);
    expect(slugifyCandidate("a", used)).toBe("a_2");
    expect(slugifyCandidate("a", used)).toBe("a_3");
  });
});

describe("toObjectCandidates", () => {
  it("keeps unique names and drops self aliases", () => {
    const result = toObjectCandidates(["设备", "设备", "故障"], 10);
    expect(result).toHaveLength(2);
    expect(result[0]).toMatchObject({ label: "设备", id: "设备", kind: "object" });
    const withAliases = toObjectCandidates(
      [{ name: "设备", aliases: ["设备", "机械设备"] }],
      10,
    );
    expect(withAliases[0].aliases).toEqual(["机械设备"]);
  });

  it("respects the max bound", () => {
    const names = Array.from({ length: MAX_AUTO_CANDIDATES + 5 }, (_, index) => `对象${index}`);
    expect(toObjectCandidates(names, MAX_AUTO_CANDIDATES)).toHaveLength(MAX_AUTO_CANDIDATES);
  });
});

describe("candidatesFromSchema / candidatesFromIr", () => {
  it("uses table comments as labels and names as aliases", () => {
    const result = candidatesFromSchema(schema);
    expect(result).toHaveLength(2);
    expect(result[0]).toMatchObject({ label: "设备台账" });
    expect(result[0].aliases).toContain("t_equip");
  });

  it("tolerates empty schema", () => {
    expect(candidatesFromSchema(null)).toEqual([]);
    expect(candidatesFromSchema(undefined)).toEqual([]);
  });

  it("maps ir objects", () => {
    expect(candidatesFromIr(ir).map((item) => item.label)).toEqual(["设备", "故障"]);
    expect(candidatesFromIr(undefined)).toEqual([]);
  });
});

describe("mergeCandidateLists", () => {
  it("dedupes by label and unions aliases", () => {
    const merged = mergeCandidateLists(
      [{ label: "设备", id: "device", kind: "object", aliases: ["装备"] }],
      [{ label: "设备", id: "device", kind: "object", aliases: ["机械设备"] }],
    );
    expect(merged).toHaveLength(1);
    expect(merged[0].aliases?.sort()).toEqual(["装备", "机械设备"].sort());
  });
});

describe("resolveTextCandidates", () => {
  it("prefers explicit lists and skips the model proposal", async () => {
    const propose = vi.fn();
    const result = await resolveTextCandidates({
      text: "设备台账",
      lists: [candidatesFromSchema(schema)],
      propose,
    });
    expect(result).toHaveLength(2);
    expect(propose).not.toHaveBeenCalled();
  });

  it("falls back to the proposal when no explicit candidates exist", async () => {
    const result = await resolveTextCandidates({
      text: "设备台账".repeat(2000),
      lists: [[]],
      propose: async () => [{ name: "设备", aliases: ["装备"] }],
    });
    expect(result).toHaveLength(1);
    expect(result[0].label).toBe("设备");
  });

  it("returns an empty list when the proposal fails", async () => {
    const result = await resolveTextCandidates({
      text: "x".repeat(80_000),
      lists: [],
      propose: async () => {
        throw new Error("boom");
      },
    });
    expect(result).toEqual([]);
  });
});
