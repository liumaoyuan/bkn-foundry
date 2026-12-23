import { describe, expect, it } from "vitest";

import { detectSheetLinks } from "../data-import.js";

describe("detectSheetLinks", () => {
  it("keeps exact same-name columns as the first choice", () => {
    const links = detectSheetLinks([
      {
        datasetId: "officers",
        label: "军官详情",
        rows: [
          { 军官ID: "OFF-1", 当前单位: "海军司令部" },
          { 军官ID: "OFF-2", 当前单位: "海军舰队指挥部" },
        ],
      },
      {
        datasetId: "history",
        label: "军官履历",
        rows: [
          { 军官ID: "OFF-1", 当前单位: "海军司令部" },
          { 军官ID: "OFF-2", 当前单位: "海军舰队指挥部" },
        ],
      },
    ]);

    expect(links[0]).toMatchObject({
      column: "军官ID",
      leftColumn: "军官ID",
      rightColumn: "军官ID",
      matchRate: 1,
    });
  });

  it("matches different column names by normalized value overlap", () => {
    const links = detectSheetLinks([
      {
        datasetId: "officers",
        label: "军官详情",
        rows: [
          { 当前单位: "海军司令部" },
          { 当前单位: "海军舰队指挥部" },
        ],
      },
      {
        datasetId: "orgs",
        label: "组织架构",
        rows: [
          { 组织名称: "海军司令部" },
          { 组织名称: "海军舰队指挥部" },
          { 组织名称: "海军一五一舰队" },
        ],
      },
    ]);

    expect(links[0]).toMatchObject({
      column: "当前单位 → 组织名称",
      leftColumn: "当前单位",
      rightColumn: "组织名称",
      matchRate: 1,
    });
  });

  it("matches contained place names after removing generic prefixes and suffixes", () => {
    const links = detectSheetLinks([
      {
        datasetId: "ships",
        label: "军舰详情",
        rows: [{ 驻泊原文: "海军左营军港" }, { 驻泊原文: "海军苏澳军港" }],
      },
      {
        datasetId: "ports",
        label: "军港清单",
        rows: [{ 军港名称: "左营" }, { 军港名称: "苏澳" }],
      },
    ]);

    expect(links[0]).toMatchObject({
      leftColumn: "驻泊原文",
      rightColumn: "军港名称",
      matchRate: 1,
    });
  });

  it("does not treat one composite officer string as a many-to-one join", () => {
    const links = detectSheetLinks([
      {
        datasetId: "officers",
        label: "军官详情",
        rows: [{ 姓名: "蒋正国" }, { 姓名: "许金腾" }, { 姓名: "樊传声" }],
      },
      {
        datasetId: "orgs",
        label: "组织架构",
        rows: [
          {
            现任军官: "蒋正国（海军司令） 许金腾（海军副司令） 樊传声（海军副司令）",
          },
        ],
      },
    ]);

    expect(links).toEqual([]);
  });

  it("does not connect unrelated datasets only because they share status", () => {
    const links = detectSheetLinks([
      {
        datasetId: "orders",
        label: "订单",
        rows: [{ order_id: "NORD001", status: "已支付" }],
      },
      {
        datasetId: "warehouses",
        label: "仓库",
        rows: [{ warehouse_id: "NWH001", status: "已支付" }],
      },
    ]);

    expect(links).toEqual([]);
  });

  it("does not use an ingestion batch_id as a business relation link", () => {
    const links = detectSheetLinks([
      {
        datasetId: "orders",
        label: "订单",
        rows: [
          { order_id: "ORD001", batch_id: "BATCH-20261218-01" },
          { order_id: "ORD002", batch_id: "BATCH-20261218-01" },
        ],
      },
      {
        datasetId: "customers",
        label: "客户",
        rows: [
          { customer_id: "CUST001", batch_id: "BATCH-20261218-01" },
          { customer_id: "CUST002", batch_id: "BATCH-20261218-01" },
        ],
      },
      {
        datasetId: "inventory",
        label: "库存",
        rows: [
          { inventory_id: "INV001", batch_id: "BATCH-20261218-01" },
          { inventory_id: "INV002", batch_id: "BATCH-20261218-01" },
        ],
      },
    ]);

    expect(links).toEqual([]);
  });

  it("recognizes business number columns such as order_no as identity links", () => {
    const links = detectSheetLinks([
      {
        datasetId: "orders",
        label: "订单",
        rows: [{ order_no: "NSO20261213001" }],
      },
      {
        datasetId: "shipments",
        label: "物流运单",
        rows: [{ order_no: "NSO20261213001" }],
      },
    ]);

    expect(links[0]).toMatchObject({
      column: "order_no",
      leftColumn: "order_no",
      rightColumn: "order_no",
      matchRate: 1,
    });
  });

  it("prefers the unique key of the parent table over another shared foreign key", () => {
    const links = detectSheetLinks([
      {
        datasetId: "copies",
        label: "馆藏副本",
        rows: [
          { 副本ID: "CP001", 馆点ID: "BR001", 书架ID: "SH001" },
          { 副本ID: "CP002", 馆点ID: "BR002", 书架ID: "SH003" },
          { 副本ID: "CP003", 馆点ID: "BR001", 书架ID: "SH002" },
        ],
      },
      {
        datasetId: "shelves",
        label: "书架区域",
        rows: [
          { 书架ID: "SH001", 馆点ID: "BR001" },
          { 书架ID: "SH002", 馆点ID: "BR001" },
          { 书架ID: "SH003", 馆点ID: "BR002" },
        ],
      },
    ]);

    expect(links[0]).toMatchObject({
      column: "书架ID",
      leftColumn: "书架ID",
      rightColumn: "书架ID",
      matchRate: 1,
    });
  });
});
