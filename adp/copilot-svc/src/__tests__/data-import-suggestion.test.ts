import { afterEach, describe, expect, it, vi } from "vitest";

import {
  suggestMappingByProfile,
  type DatasetProfile,
} from "../data-import.js";

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

function mockObjectTypes(
  objectTypes: Array<{
    id: string;
    name: string;
    primary_keys: string[];
    data_properties: Array<{ name: string; display_name: string; type: string }>;
  }>,
) {
  globalThis.fetch = vi.fn(async (input) => {
    const url = String(input);
    if (url.endsWith("/object-types")) {
      return new Response(
        JSON.stringify({
          entries: objectTypes.map(({ id, name }) => ({ id, name })),
        }),
        { status: 200 },
      );
    }
    const id = decodeURIComponent(url.split("/").pop() ?? "");
    const item = objectTypes.find((entry) => entry.id === id);
    return new Response(JSON.stringify({ entries: item ? [item] : [] }), {
      status: item ? 200 : 404,
    });
  }) as typeof fetch;
}

describe("data import mapping suggestions", () => {
  it("matches order_id by name and never guesses missing identifiers from other columns", async () => {
    mockObjectTypes([{
      id: "order",
      name: "订单",
      primary_keys: ["order_id"],
      data_properties: [
        { name: "id", display_name: "ID", type: "string" },
        { name: "order_id", display_name: "订单编号", type: "string" },
        { name: "status", display_name: "状态", type: "string" },
      ],
    }]);
    const profile: DatasetProfile = {
      dataset: {
        id: "orders", name: "订单", dataType: "tabular",
        description: "", recordCount: 1, targetTable: "orders",
      },
      total: 1,
      sampled: 1,
      fields: [
        { name: "order_id", type: "number", distinctCount: 1, nullRate: 0, samples: ["0001"] },
        { name: "status", type: "string", distinctCount: 1, nullRate: 0, samples: ["已付款"] },
      ],
    };
    const result = await suggestMappingByProfile("token", "kn", profile);
    expect(result.mapping.objects[0]?.primaryKeyColumn).toBe("order_id");
    expect(result.mapping.objects[0]?.fields).toEqual([
      { sourceColumn: "order_id", propertyName: "order_id", type: "string" },
      { sourceColumn: "status", propertyName: "status", type: "string" },
    ]);
    profile.fields[0].name = "其他订单编号";
    const missing = await suggestMappingByProfile("token", "kn", profile, { allowFallback: true });
    expect(missing.mapping.objects).toEqual([]);
  });

  it("does not force unrelated fields into the first object type for batch previews", async () => {
    globalThis.fetch = vi.fn(async (input) => {
      const url = String(input);
      if (url.endsWith("/object-types")) {
        return new Response(
          JSON.stringify({ entries: [{ id: "warehouse", name: "仓库" }] }),
          { status: 200 },
        );
      }
      return new Response(
        JSON.stringify({
          entries: [
            {
              id: "warehouse",
              name: "仓库",
              primary_keys: ["warehouse_id"],
              data_properties: [
                { name: "warehouse_id", display_name: "仓库ID", type: "string" },
                { name: "warehouse_name", display_name: "仓库名称", type: "string" },
                { name: "warehouse_type", display_name: "仓库类型", type: "string" },
                { name: "status", display_name: "仓库状态", type: "string" },
              ],
            },
          ],
        }),
        { status: 200 },
      );
    }) as typeof fetch;
    const profile: DatasetProfile = {
      dataset: {
        id: "observations",
        name: "海洋观测",
        dataType: "tabular",
        description: "",
        recordCount: 10,
        targetTable: "observations",
      },
      total: 10,
      sampled: 10,
      fields: [
        {
          name: "station_id",
          type: "string",
          distinctCount: 10,
          nullRate: 0,
          samples: [],
        },
        {
          name: "latitude",
          type: "number",
          distinctCount: 10,
          nullRate: 0,
          samples: [],
        },
      ],
    };

    const result = await suggestMappingByProfile("token", "kn-demo", profile);

    expect(result.mapping.objects).toEqual([]);
    expect(result.warnings.join(" ")).toContain("未匹配到对象类型");
  });

  it("uses the worksheet name to disambiguate identical object shapes", async () => {
    mockObjectTypes([
      {
        id: "fleet",
        name: "舰队",
        primary_keys: ["id"],
        data_properties: [
          { name: "id", display_name: "ID", type: "string" },
          { name: "name", display_name: "舰队名称", type: "string" },
        ],
      },
      {
        id: "military_harbor",
        name: "军港",
        primary_keys: ["id"],
        data_properties: [
          { name: "id", display_name: "ID", type: "string" },
          { name: "name", display_name: "名称", type: "string" },
        ],
      },
    ]);
    const profile: DatasetProfile = {
      dataset: {
        id: "navy",
        name: "台湾海军数据",
        dataType: "tabular",
        description: "",
        recordCount: 4,
        targetTable: "台湾海军军港基础数据_军港",
      },
      total: 4,
      sampled: 4,
      fields: [
        { name: "id", type: "string", distinctCount: 4, nullRate: 0, samples: [] },
        { name: "name", type: "string", distinctCount: 4, nullRate: 0, samples: [] },
      ],
    };

    const result = await suggestMappingByProfile("token", "kn-demo", profile);

    expect(result.mapping.objects.map((item) => item.objectTypeId)).toEqual([
      "military_harbor",
    ]);
    expect(result.mapping.routingMode).toBe("single");
  });

  it("maps every observation object mentioned by a combined weather, sea and tide sheet", async () => {
    mockObjectTypes([
      {
        id: "weather_data",
        name: "气象数据",
        primary_keys: ["id"],
        data_properties: [
          { name: "date", display_name: "日期", type: "datetime" },
          { name: "temperature", display_name: "平均气温", type: "number" },
          { name: "precipitation", display_name: "降水量", type: "number" },
          { name: "wind_speed", display_name: "平均风速", type: "number" },
        ],
      },
      {
        id: "sea_state_data",
        name: "海况数据",
        primary_keys: ["id"],
        data_properties: [
          { name: "date", display_name: "日期", type: "datetime" },
          { name: "wave_height", display_name: "最大浪高", type: "number" },
          { name: "wave_period", display_name: "最大浪周期", type: "number" },
        ],
      },
      {
        id: "tide_data",
        name: "潮汐数据",
        primary_keys: ["id"],
        data_properties: [
          { name: "date", display_name: "日期", type: "datetime" },
          { name: "tide_range", display_name: "潮差", type: "number" },
          { name: "tide_level", display_name: "潮位最高", type: "number" },
        ],
      },
    ]);
    const profile: DatasetProfile = {
      dataset: {
        id: "navy",
        name: "台湾海军数据",
        dataType: "tabular",
        description: "",
        recordCount: 274,
        targetTable: "OpenMeteo_四港(气象+海况+潮汐潮流)_左营军港",
      },
      total: 274,
      sampled: 50,
      fields: [
        { name: "日期", type: "datetime", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "平均气温 ℃", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "降水量 mm", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "平均风速 km/h", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "最大浪高 m", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "最大浪周期 s", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "潮差 m", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
        { name: "潮位最高 m", type: "number", distinctCount: 50, nullRate: 0, samples: [] },
      ],
    };

    const result = await suggestMappingByProfile("token", "kn-demo", profile);

    expect(result.mapping.objects.map((item) => item.objectTypeId)).toEqual(
      expect.arrayContaining(["weather_data", "sea_state_data", "tide_data"]),
    );
    expect(result.mapping.routingMode).toBe("project");
  });

  it("leaves structurally identical candidates for manual selection when names do not disambiguate", async () => {
    mockObjectTypes([
      {
        id: "fleet",
        name: "舰队",
        primary_keys: ["id"],
        data_properties: [
          { name: "id", display_name: "ID", type: "string" },
          { name: "name", display_name: "名称", type: "string" },
        ],
      },
      {
        id: "military_harbor",
        name: "军港",
        primary_keys: ["id"],
        data_properties: [
          { name: "id", display_name: "ID", type: "string" },
          { name: "name", display_name: "名称", type: "string" },
        ],
      },
    ]);
    const profile: DatasetProfile = {
      dataset: {
        id: "registry",
        name: "基础名录",
        dataType: "tabular",
        description: "",
        recordCount: 4,
        targetTable: "基础名录",
      },
      total: 4,
      sampled: 4,
      fields: [
        { name: "id", type: "string", distinctCount: 4, nullRate: 0, samples: [] },
        { name: "name", type: "string", distinctCount: 4, nullRate: 0, samples: [] },
      ],
    };

    const result = await suggestMappingByProfile("token", "kn-demo", profile);

    expect(result.mapping.objects).toEqual([]);
    expect(result.mapping.routingMode).toBe("single");
    expect(result.warnings.join(" ")).toContain("字段结构完全相同");
  });
});
