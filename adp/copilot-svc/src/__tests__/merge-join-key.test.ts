import { describe, expect, it } from "vitest";

import { pickJoinKey } from "../data-import.js";

describe("pickJoinKey", () => {
  it("ignores ingestion batch columns even when every row shares the same value", () => {
    const warehouses = [{ batch_id: "batch-1", warehouse_id: "W1", name: "华东仓" }];
    const customers = [{ batch_id: "batch-1", customer_id: "C1", name: "张三" }];

    expect(pickJoinKey([warehouses, customers])).toBe("");
  });

  it("ignores timestamp and system columns that happen to share values across tables", () => {
    const warehouses = [
      { recorded_at: "2026-12-22T09:00:00Z", status: "active", warehouse_id: "W1" },
    ];
    const customers = [
      { recorded_at: "2026-12-22T09:00:00Z", status: "active", customer_id: "C1" },
    ];

    expect(pickJoinKey([warehouses, customers])).toBe("");
  });

  it("uses a real shared business key with full bidirectional coverage", () => {
    const orders = [
      { order_id: "O1", order_no: "SO1" },
      { order_id: "O2", order_no: "SO2" },
    ];
    const details = [
      { order_id: "O1", product_id: "P1" },
      { order_id: "O2", product_id: "P2" },
      { order_id: "O1", product_id: "P3" },
    ];

    expect(pickJoinKey([orders, details])).toBe("order_id");
  });

  it("rejects weak accidental overlap such as unrelated numeric id ranges", () => {
    const warehouses = [{ id: "1" }, { id: "2" }, { id: "3" }];
    const customers = [{ id: "1" }, { id: "2" }, { id: "3" }, { id: "4" }, { id: "5" }];

    expect(pickJoinKey([warehouses, customers])).toBe("");
  });
});
