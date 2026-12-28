import { describe, expect, it } from "vitest";

import {
  classifyImportTarget,
  importResourceNeedsSchemaRepair,
  transformRecords,
  usableImportStorage,
} from "../data-import.js";

describe("data import target selection", () => {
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
