import { describe, expect, it } from "vitest";

import { compileIrToBkn } from "../ir-to-bkn.js";

describe("compileIrToBkn", () => {
  it("writes platform-importable object keys and relation mappings", () => {
    const files = compileIrToBkn({
      networkId: "orders",
      networkName: "订单网络",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          primaryKey: "order_id",
          displayKey: "order_id",
          properties: [
            { name: "order_id", displayName: "订单编号", type: "string" },
            { name: "customer_id", displayName: "客户编号", type: "string" },
          ],
        },
        {
          id: "customer",
          name: "客户",
          primaryKey: "customer_id",
          displayKey: "customer_id",
          properties: [
            { name: "customer_id", displayName: "客户编号", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "order_belongs_customer",
          name: "属于客户",
          source: "order",
          target: "customer",
          mapping: [{ sourceProperty: "customer_id", targetProperty: "customer_id" }],
        },
      ],
    });

    const objectFile = files.find((file) => file.path === "object_types/order.bkn")?.content;
    const relationFile = files.find(
      (file) => file.path === "relation_types/order_belongs_customer.bkn",
    )?.content;

    expect(objectFile).toContain("Primary Keys: order_id");
    expect(objectFile).toContain("Display Key: order_id");
    expect(objectFile).toContain("Incremental Key: \n");
    expect(relationFile).toContain("| customer_id | customer_id |");
    expect(relationFile).not.toContain("| id | id |");
  });

  it("falls back to existing primary-key properties when relation mappings are absent", () => {
    const files = compileIrToBkn({
      networkId: "orders",
      networkName: "订单网络",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          properties: [{ name: "order_id", displayName: "订单编号", type: "string" }],
        },
        {
          id: "customer",
          name: "客户",
          primaryKey: "customer_id",
          properties: [
            { name: "customer_id", displayName: "客户编号", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "order_belongs_customer",
          name: "属于客户",
          source: "order",
          target: "customer",
        },
      ],
    });

    expect(
      files.find(
        (file) => file.path === "relation_types/order_belongs_customer.bkn",
      )?.content,
    ).toContain("| order_id | customer_id |");
  });

  it("exports platform-safe property types and primary keys", () => {
    const files = compileIrToBkn({
      networkId: "weather",
      networkName: "海况",
      objectTypes: [
        {
          id: "weather_record",
          name: "气象海况记录",
          primaryKey: "column_1",
          displayKey: "column_1",
          properties: [
            { name: "id", displayName: "编号", type: "string" },
            { name: "column_1", displayName: "日期", type: "datetime" },
            { name: "temperature", displayName: "温度", type: "number" },
          ],
        },
      ],
      relations: [],
    });

    const objectFile = files.find(
      (file) => file.path === "object_types/weather_record.bkn",
    )?.content;
    expect(objectFile).toContain("| temperature | 温度 | float |");
    expect(objectFile).toContain("Primary Keys: id");
    expect(objectFile).toContain("Display Key: column_1");
    expect(objectFile).toContain("Incremental Key: \n");
    expect(objectFile).not.toContain("| temperature | 温度 | number |");
    expect(objectFile).not.toContain("Primary Keys: column_1");
  });
});
