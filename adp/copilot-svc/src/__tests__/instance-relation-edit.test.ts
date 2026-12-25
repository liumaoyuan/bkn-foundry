import { describe, expect, it } from "vitest";

import {
  applyInstanceRelationEdit,
  restoreInstanceRelation,
  type EditableInstanceRelation,
} from "../instance-relation-edit.js";

const source: EditableInstanceRelation = {
  relationTypeId: "rel_officer_serves_org",
  sourceTypeId: "officer",
  sourceInstanceId: "officer-1",
  targetTypeId: "organization",
  targetInstanceId: "organization-1",
  properties: { source: "auto" },
  validFrom: "2020-01-01",
  validTo: null,
  manualEdited: false,
};

describe("instance relation manual correction", () => {
  it("stores the recognized values when the first manual edit is applied", () => {
    const result = applyInstanceRelationEdit(source, {
      targetInstanceId: "organization-2",
      validTo: "2024-12-31",
    });

    expect(result).toMatchObject({
      targetInstanceId: "organization-2",
      validTo: "2024-12-31",
      manualEdited: true,
      sourceValues: source,
    });
  });

  it("keeps the original recognized values across later manual edits", () => {
    const first = applyInstanceRelationEdit(source, {
      relationTypeId: "rel_officer_commands_org",
    });
    const second = applyInstanceRelationEdit(first, {
      properties: { source: "manual", note: "二次修正" },
    });

    expect(second.sourceValues).toEqual(source);
    expect(second).toMatchObject({
      relationTypeId: "rel_officer_commands_org",
      properties: { source: "manual", note: "二次修正" },
      manualEdited: true,
    });
  });

  it("restores recognized values and clears the manual edit marker", () => {
    const edited = applyInstanceRelationEdit(source, {
      sourceInstanceId: "officer-2",
      validFrom: null,
    });
    const restored = restoreInstanceRelation(edited);

    expect(restored).toMatchObject(source);
    expect(restored.manualEdited).toBe(false);
    expect(restored.sourceValues).toBeUndefined();
  });
});
