import { describe, expect, it } from "vitest";

import { selectSuggestedMappingCandidates } from "../data-import.js";

describe("selectSuggestedMappingCandidates", () => {
  it("keeps only the dominant object when a relational table has a clear owner", () => {
    const selected = selectSuggestedMappingCandidates([
      { id: "order", score: 8, matchesPrimaryKey: true },
      { id: "shipment", score: 3, matchesPrimaryKey: false },
      { id: "exception", score: 3, matchesPrimaryKey: false },
    ]);

    expect(selected.map((item) => item.id)).toEqual(["order"]);
  });

  it("keeps multiple objects when a wide table matches them at similar strength", () => {
    const selected = selectSuggestedMappingCandidates([
      { id: "order", score: 5, matchesPrimaryKey: true },
      { id: "product", score: 5, matchesPrimaryKey: false },
      { id: "customer", score: 4, matchesPrimaryKey: false },
    ]);

    expect(selected.map((item) => item.id)).toEqual(["order", "product", "customer"]);
  });
});
