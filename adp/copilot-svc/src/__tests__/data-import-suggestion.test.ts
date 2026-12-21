import { afterEach, describe, expect, it, vi } from "vitest";

import {
  suggestMappingByProfile,
  type DatasetProfile,
} from "../data-import.js";

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
});

describe("data import mapping suggestions", () => {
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
});
