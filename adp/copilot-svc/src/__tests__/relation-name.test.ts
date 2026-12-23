import { describe, expect, it } from "vitest";

import { simplifyGeneratedRelationNames } from "../relation-name.js";
import type { OntologyIr } from "../types/ir.js";

const objects = [
  { id: "order", name: "订单", properties: [] },
  { id: "order_line", name: "订单行", properties: [] },
  { id: "product", name: "商品", properties: [] },
  { id: "inventory", name: "库存", properties: [] },
  { id: "warehouse", name: "仓库", properties: [] },
  { id: "customer", name: "客户", properties: [] },
  { id: "shipment", name: "物流运单", properties: [] },
  { id: "fulfillment_exception", name: "履约异常", properties: [] },
];

const makeIr = (name: string, source: string, target: string): OntologyIr => ({
  networkId: "test",
  networkName: "测试",
  objectTypes: objects,
  relations: [{ id: "relation", name, source, target }],
});

describe("simplifyGeneratedRelationNames", () => {
  it("removes endpoint object names while keeping a meaningful relation verb", () => {
    expect(
      simplifyGeneratedRelationNames(makeIr("存放商品", "inventory", "product"))
        .relations[0]?.name,
    ).toBe("存放");
    expect(
      simplifyGeneratedRelationNames(
        makeIr("库存存放于仓库", "inventory", "warehouse"),
      ).relations[0]?.name,
    ).toBe("存放于");
    expect(
      simplifyGeneratedRelationNames(
        makeIr("订单包含订单行", "order", "order_line"),
      ).relations[0]?.name,
    ).toBe("包含");
  });

  it("keeps the original name when stripping would make it too short", () => {
    expect(
      simplifyGeneratedRelationNames(
        makeIr("商品有库存", "product", "inventory"),
      ).relations[0]?.name,
    ).toBe("商品有库存");
  });

  it("replaces generic relation names with endpoint-specific verbs", () => {
    expect(
      simplifyGeneratedRelationNames(makeIr("关联", "order_line", "order"))
        .relations[0]?.name,
    ).toBe("属于");
    expect(
      simplifyGeneratedRelationNames(
        makeIr("订单行关联订单", "order_line", "order"),
      ).relations[0]?.name,
    ).toBe("属于");
    expect(
      simplifyGeneratedRelationNames(makeIr("关联", "order", "customer"))
        .relations[0]?.name,
    ).toBe("下单");
    expect(
      simplifyGeneratedRelationNames(makeIr("关联", "shipment", "order"))
        .relations[0]?.name,
    ).toBe("承运");
    expect(
      simplifyGeneratedRelationNames(
        makeIr("关联", "fulfillment_exception", "order"),
      ).relations[0]?.name,
    ).toBe("归属");
  });

  it("keeps a generic relation name when the endpoint pair has no fallback", () => {
    expect(
      simplifyGeneratedRelationNames(makeIr("关联", "warehouse", "customer"))
        .relations[0]?.name,
    ).toBe("关联");
  });
});
