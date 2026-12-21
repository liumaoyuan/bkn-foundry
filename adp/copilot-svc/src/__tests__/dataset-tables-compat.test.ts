import { describe, expect, it } from "vitest";

import { mapDataDataset, resolveDatasetTableId } from "../data-import.js";

describe("mapDataDataset", () => {
  it("exposes one implicit table for legacy single-table datasets", () => {
    const mapped = mapDataDataset({
      id: "ds-orders",
      name: "订单",
      data_type: "tabular",
      description: "",
      record_count: 10,
      target_table: "orders",
    });

    expect(mapped.defaultTableId).toBe("ds-orders");
    expect(mapped.tables).toEqual([
      expect.objectContaining({
        id: "ds-orders",
        datasetId: "ds-orders",
        displayName: "订单",
        recordCount: 10,
        isDefault: true,
      }),
    ]);
  });

  it("preserves native table metadata when the backend provides it", () => {
    const mapped = mapDataDataset({
      id: "ds-excel",
      name: "工作簿",
      data_type: "tabular",
      description: "",
      record_count: 5,
      target_table: "",
      default_table_id: "tbl-2",
      tables: [
        {
          id: "tbl-1",
          display_name: "汇总",
          record_count: 2,
          table_type: "sheet",
          is_default: false,
        },
        {
          id: "tbl-2",
          display_name: "明细",
          record_count: 3,
          table_type: "sheet",
          is_default: true,
        },
      ],
    });

    expect(mapped.defaultTableId).toBe("tbl-2");
    expect(mapped.tables?.map((table) => table.displayName)).toEqual([
      "汇总",
      "明细",
    ]);
  });
});

describe("resolveDatasetTableId", () => {
  it("treats the implicit legacy table id as no table id", () => {
    expect(resolveDatasetTableId("ds-orders", "ds-orders")).toBe("");
  });

  it("preserves real table ids", () => {
    expect(resolveDatasetTableId("ds-excel", "tbl-2")).toBe("tbl-2");
    expect(resolveDatasetTableId("ds-excel", "")).toBe("");
  });
});
