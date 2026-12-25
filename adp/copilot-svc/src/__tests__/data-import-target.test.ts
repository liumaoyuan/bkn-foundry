import { describe, expect, it } from "vitest";

import { classifyImportTarget } from "../data-import.js";

describe("data import target selection", () => {
  it("keeps physical table resources as table targets", () => {
    expect(classifyImportTarget({ category: "table" })).toBe("table");
  });

  it("distinguishes dataset resources from physical tables", () => {
    expect(classifyImportTarget({ category: "dataset" })).toBe("dataset");
    expect(classifyImportTarget(undefined)).toBeUndefined();
  });

});
