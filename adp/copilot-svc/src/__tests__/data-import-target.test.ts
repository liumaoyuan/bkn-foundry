import { afterEach, describe, expect, it, vi } from "vitest";

import {
  classifyImportTarget,
  fetchTableRows,
  importFileRecords,
  importResourceNeedsSchemaRepair,
  transformRecords,
  usableImportStorage,
} from "../data-import.js";

// Keep import history and all gateway requests isolated from the local stack.
vi.mock("node:fs", async (importOriginal) => ({
  ...(await importOriginal<typeof import("node:fs")>()),
  existsSync: () => false,
  mkdirSync: vi.fn(),
  writeFileSync: vi.fn(),
}));

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("full replacement in an existing resource", () => {
  async function replaceOrders(
    options: { shared?: boolean; incomplete?: boolean; failDelete?: boolean; csv?: string; empty?: boolean } = {},
  ) {
    const operations: string[] = [];
    vi.stubGlobal("fetch", async (input: string, init?: RequestInit) => {
      const url = new URL(input);
      const method = init?.method ?? "GET";
      const body = JSON.parse(String(init?.body ?? "{}"));
      if (url.pathname.endsWith("/object-types/order") && method === "GET") {
        return Response.json({ entries: [{
          id: "order", name: "订单", primary_keys: ["order_id"],
          data_source: { type: "resource", id: "orders" },
          resource_shared: url.searchParams.has("include_resource_usage") ? !!options.shared : undefined,
          data_properties: [{ name: "order_id", mapped_field: { name: "oid" } }, { name: "status" }],
        }] });
      }
      if (input.endsWith("/storage/object/order?operation=ensure") && method === "POST") {
        return Response.json({ state: "ready", resource_id: "orders", created: false, primary_keys: ["order_id"] });
      }
      if (input.endsWith("/resources/orders/data") && method === "POST") {
        expect(new Headers(init?.headers).get("X-HTTP-Method-Override")).toBe("GET");
        if (body.paging.cursor) {
          expect(body).toEqual({ paging: { cursor: "page-2" } });
          operations.push("read remaining keys");
          return Response.json({ entries: [{ oid: "old-only" }], total_count: 2 });
        }
        expect(body).toMatchObject({ output_fields: ["oid"], need_total: true, ignore_local_index: true });
        operations.push("read keys");
        if (options.empty) return Response.json({ entries: [], total_count: 0 });
        return Response.json({
          entries: [{ oid: "kept" }], total_count: 2,
          paging: { next_cursor: options.incomplete ? null : "page-2" },
        });
      }
      if (input.endsWith("/object-types/order/instances")) {
        const id = body.primary_key_values?.order_id ?? body.properties?.order_id;
        operations.push(`${method} ${id}`);
        if (options.failDelete && method === "DELETE" && id === "old-only") {
          return Response.json({}, { status: 409 });
        }
        return Response.json({});
      }
      if (method !== "GET") operations.push(`unexpected ${method} ${url.pathname}`);
      return Response.json({ entries: [] });
    });
    const report = await importFileRecords(
      "token", "orders.csv",
      Buffer.from(options.csv ?? "order_id,status
kept,paid
new,unpaid
"),
      "kn",
      { objects: [{
        objectTypeId: "order",
        objectTypeName: "订单",
        fields: ["order_id", "status"].map((name) => ({
          sourceColumn: name, propertyName: name, type: "string" as const,
        })),
      }] },
      { writeMode: "replace" },
    );
    return { report, operations };
  }

  it("paginates the source table once so later rows are not lost", async () => {
    const source = [{ id: 1 }, { id: 2 }, { id: 3 }];
    vi.stubGlobal("fetch", async (_input: string, init: RequestInit) => {
      const { query, paging } = JSON.parse(String(init.body));
      expect(query).toBe("SELECT * FROM {{orders}}");
      return Response.json({ entries: source.slice(paging.offset, paging.offset + paging.limit) });
    });
    expect(await fetchTableRows("token", "orders", 4, 2)).toEqual(source);
  });

  it("collects all mapped old keys, deletes old-only and matching instances, then creates", async () => {
    const { report, operations } = await replaceOrders();
    expect(report.ok).toBe(true);
    expect(report.objects[0]).toMatchObject({ resourceId: "orders", deleted: 2, written: 2, failed: 0 });
    expect(operations).toEqual([
      "read keys", "read remaining keys", "DELETE kept", "DELETE old-only", "POST kept", "POST new",
    ]);
  });

  it("does not try to delete incoming keys from an empty table", async () => {
    const { report, operations } = await replaceOrders({ empty: true });
    expect(report.ok).toBe(true);
    expect(operations).toEqual(["read keys", "POST kept", "POST new"]);
  });

  it("leaves a shared resource untouched", async () => {
    const { report, operations } = await replaceOrders({ shared: true });
    expect(report.objects[0].error).toContain("共用");
    expect(operations).toEqual([]);
  });

  it("does not delete if any incoming business key is missing", async () => {
    const { report, operations } = await replaceOrders({ csv: "order_id,status
new,paid
,unpaid
" });
    expect(report.error).toContain("已取消全量替换");
    expect(operations).toEqual([]);
  });

  it("does not start deleting when a key page is missing", async () => {
    const { report, operations } = await replaceOrders({ incomplete: true });
    expect(report.objects[0].error).toContain("未完整读取");
    expect(operations).toEqual(["read keys"]);
  });

  it("does not insert after a failed deletion and reports partial progress", async () => {
    const { report, operations } = await replaceOrders({ failDelete: true });
    expect(report.ok).toBe(false);
    expect(report.objects[0]).toMatchObject({ deleted: 1, written: 0, failed: 2 });
    expect(operations).toEqual(["read keys", "read remaining keys", "DELETE kept", "DELETE old-only"]);
  });
});

describe("data import target selection", () => {
  it("uses the same CSV key for lookup and creation without copying it into id", async () => {
    const writes: Array<{ method: string; body: unknown }> = [];
    vi.stubGlobal("fetch", async (input: string, init?: RequestInit) => {
      if (input.endsWith("/object-types/order")) {
        return Response.json({ entries: [{
          id: "order", name: "订单", primary_keys: ["order_id"],
          data_properties: [{ name: "order_id" }, { name: "id" }, { name: "status" }],
        }] });
      }
      if (input.includes("/storage/object/order?operation=ensure")) {
        return Response.json({
          state: "ready", resource_id: "orders", created: false, primary_keys: ["order_id"],
        });
      }
      if (input.endsWith("/instances")) {
        writes.push({ method: init?.method ?? "", body: JSON.parse(String(init?.body)) });
        return Response.json({}, { status: init?.method === "PATCH" ? 404 : 201 });
      }
      return Response.json({ entries: [] });
    });
    const result = await importFileRecords(
      "token", "orders.csv",
      Buffer.from("order_id,id,status\n000123,,paid\n,other,unpaid\n"),
      "kn",
      {
        identityMode: "system",
        objects: [{
          objectTypeId: "order",
          objectTypeName: "订单",
          fields: ["order_id", "id", "status"].map((name) => ({
            sourceColumn: name, propertyName: name, type: "string" as const,
          })),
        }],
      },
    );

    expect(result.routing).toMatchObject({ assigned: 1, skipped: 1 });
    expect(writes).toEqual([
      {
        method: "PATCH",
        body: {
          branch: "main", primary_key_values: { order_id: "000123" },
          properties: { id: null, status: "paid" },
        },
      },
      {
        method: "POST",
        body: { branch: "main", properties: { order_id: "000123", id: null, status: "paid" } },
      },
    ]);
  });

  it("uses both keys for deduplication and preserves separately mapped ids", () => {
    const result = transformRecords(
      [
        { product: "A", warehouse: "WH1", id: "1" },
        { product: "A", warehouse: "WH2", id: "2" },
        { product: "A", warehouse: "WH2", id: "3" },
        { product: "B", warehouse: "", id: "4" },
      ],
      {
        objects: [{
          objectTypeId: "stock",
          objectTypeName: "库存",
          primaryKeyColumn: "product",
          fields: ["product", "warehouse", "id"].map((name) => ({
            sourceColumn: name, propertyName: name, type: "string" as const,
          })),
        }],
      },
      new Map([["stock", ["product", "warehouse"]]]),
    );
    expect(result.documents.stock.map((doc) => doc.id)).toEqual(["1", "3"]);
    expect(result.stats.deduped).toBe(1);
    expect(result.stats.skipped).toBe(1);
  });

  it("keeps the original binding and blocks writes to unavailable storage", () => {
    const target = {
      state: "ready", resource_id: "r1", resource_name: "客户",
      primary_keys: ["customer_id"], created: false,
    };
    for (const state of ["ready", "external", "dataset"]) {
      expect(usableImportStorage({ ...target, state }).resource_id).toBe("r1");
    }
    for (const state of ["table_unavailable", "schema_conflict", "missing_resource", "unbound", "unknown"]) {
      expect(() => usableImportStorage({ ...target, state })).toThrow();
    }
    expect(() => usableImportStorage({ ...target, resource_id: "" })).toThrow();
  });

  it("keeps physical table resources as table targets", () => {
    expect(classifyImportTarget({ category: "table" })).toBe("table");
  });

  it("distinguishes dataset resources from physical tables", () => {
    expect(classifyImportTarget({ category: "dataset" })).toBe("dataset");
    expect(classifyImportTarget(undefined)).toBeUndefined();
  });

  it("detects a stale imported table schema that omits the object id", () => {
    const objectType = {
      id: "warehouse",
      name: "仓库",
      data_properties: [{ name: "id" }, { name: "warehouse_id" }],
    };
    const resource = {
      id: "resource-1",
      name: "kn_warehouse_import_1",
      category: "table",
      schema_definition: [{ name: "warehouse_id" }],
      index_config: { primary_key_fields: ["warehouse_id"] },
    };
    expect(
      importResourceNeedsSchemaRepair(resource, objectType, "warehouse_id"),
    ).toBe(true);
    expect(
      importResourceNeedsSchemaRepair(
        {
          ...resource,
          schema_definition: [{ name: "id" }, { name: "warehouse_id" }],
        },
        objectType,
        "warehouse_id",
      ),
    ).toBe(false);
  });

});
