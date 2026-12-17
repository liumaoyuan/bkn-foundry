import { describe, expect, it } from "vitest";

import {
  mergeRelationValidityMappings,
  normalizeRelationValidity,
} from "../relation-validity.js";

describe("relation validity mappings", () => {
  it("normalizes blank values so an existing mapping can be cleared", () => {
    expect(
      normalizeRelationValidity({
        validFromProperty: " start_date ",
        validToProperty: "  ",
      }),
    ).toEqual({
      validFromProperty: "start_date",
      validToProperty: "",
    });
  });

  it("merges persisted validity fields into backend relation mappings", () => {
    expect(
      mergeRelationValidityMappings(
        [
          {
            id: "serves",
            name: "任职于",
            sourceObjectTypeId: "officer",
            targetObjectTypeId: "organization",
            sourceProperty: "org_ref",
            targetProperty: "org_id",
          },
          {
            id: "berths",
            name: "驻泊于",
            sourceObjectTypeId: "ship",
            targetObjectTypeId: "port",
            sourceProperty: "base_id",
            targetProperty: "base_id",
          },
        ],
        [
          {
            relationTypeId: "serves",
            validFromProperty: "start_date",
            validToProperty: "end_date",
          },
        ],
      ),
    ).toEqual([
      {
        id: "serves",
        name: "任职于",
        sourceObjectTypeId: "officer",
        targetObjectTypeId: "organization",
        sourceProperty: "org_ref",
        targetProperty: "org_id",
        validFromProperty: "start_date",
        validToProperty: "end_date",
      },
      {
        id: "berths",
        name: "驻泊于",
        sourceObjectTypeId: "ship",
        targetObjectTypeId: "port",
        sourceProperty: "base_id",
        targetProperty: "base_id",
        validFromProperty: "",
        validToProperty: "",
      },
    ]);
  });
});
