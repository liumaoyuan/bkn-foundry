import { describe, expect, it } from "vitest";

import { applyImportRowEdits } from "../data-import.js";

describe("applyImportRowEdits", () => {
  it("applies cell overrides before removing excluded rows", () => {
    const source = [
      { ship_id: "S01", name: "旧名称" },
      { ship_id: "S02", name: "保留" },
      { ship_id: "S03", name: "删除" },
    ];

    const result = applyImportRowEdits(source, {
      overrides: {
        0: { name: "新名称" },
        1: { ship_id: "S02-EDIT" },
      },
      excludeIndexes: [2],
    });

    expect(result).toEqual([
      { ship_id: "S01", name: "新名称" },
      { ship_id: "S02-EDIT", name: "保留" },
    ]);
    expect(source[0].name).toBe("旧名称");
  });

  it("preserves one-character column overrides", () => {
    const result = applyImportRowEdits([{ 舰: "旧舰", 名: "一号" }], {
      overrides: { 0: { 舰: "新舰" } },
    });

    expect(result).toEqual([{ 舰: "新舰", 名: "一号" }]);
  });
});
