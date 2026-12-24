import { describe, expect, it } from "vitest";

import { compileIrToKnPayload } from "../ir-to-kn.js";

describe("compileIrToKnPayload colors", () => {
  it("assigns a different color to every exported object by default", () => {
    const payload = compileIrToKnPayload({
      networkId: "kn_colors",
      networkName: "颜色测试",
      objectTypes: Array.from({ length: 16 }, (_, index) => ({
        id: `object_${index + 1}`,
        name: `对象${index + 1}`,
        properties: [],
      })),
      relations: [],
    });

    const colors = payload.object_types.map((item) => item.color);
    expect(colors).toHaveLength(16);
    expect(colors.every((color) => /^#[0-9a-f]{6}$/i.test(color))).toBe(true);
    expect(new Set(colors).size).toBe(16);
  });

  it("keeps colors already chosen by the editor", () => {
    const payload = compileIrToKnPayload({
      networkId: "kn_colors_explicit",
      networkName: "颜色测试",
      objectTypes: [
        { id: "order", name: "订单", color: "#123456", properties: [] },
        { id: "customer", name: "客户", color: "#abcdef", properties: [] },
      ],
      relations: [],
    });

    expect(payload.object_types.map((item) => item.color)).toEqual([
      "#123456",
      "#abcdef",
    ]);
  });

  it("repairs platform-invalid primary keys and numeric property types", () => {
    const payload = compileIrToKnPayload({
      networkId: "weather",
      networkName: "海况",
      objectTypes: [
        {
          id: "weather_record",
          name: "气象海况记录",
          primaryKey: "column_1",
          displayKey: "id",
          properties: [
            { name: "id", displayName: "编号", type: "string" },
            { name: "column_1", displayName: "日期", type: "datetime" },
            { name: "temperature", displayName: "温度", type: "number" },
          ],
        },
      ],
      relations: [],
    });

    expect(payload.object_types[0]?.primary_keys).toEqual(["id"]);
    expect(payload.object_types[0]?.display_key).toBe("id");
    expect(payload.object_types[0]?.incremental_key).toBe("");
    expect(
      payload.object_types[0]?.data_properties.find(
        (property) => property.name === "temperature",
      )?.type,
    ).toBe("float");
  });
});
