import { describe, expect, it } from "vitest";

import {
  classifyImportTarget,
  importResourceNeedsSchemaRepair,
} from "../data-import.js";

describe("data import target selection", () => {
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
