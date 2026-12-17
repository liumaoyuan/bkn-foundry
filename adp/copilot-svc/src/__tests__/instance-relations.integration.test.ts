import { afterEach, describe, expect, it } from "vitest";

import {
  addInstanceRelations,
  deleteInstanceRelation,
  instanceRelationsEnabled,
  listInstanceRelations,
  restoreInstanceRelation,
  updateInstanceRelation,
} from "../instance-relations.js";

const enabled = instanceRelationsEnabled();
const networkId = `test-manual-fallback-${Date.now().toString(36)}`;

describe.skipIf(!enabled)("instance relations persistence with manual fallback", () => {
  afterEach(async () => {
    const rows = await listInstanceRelations(networkId);
    await Promise.all(rows.map((row) => deleteInstanceRelation(networkId, row.id)));
  });

  it("updates editable fields, keeps recognized values and restores them", async () => {
    await addInstanceRelations(networkId, [
      {
        relationTypeId: "rel_officer_serves_org",
        sourceTypeId: "officer",
        sourceInstanceId: "officer-1",
        targetTypeId: "organization",
        targetInstanceId: "organization-1",
        properties: { source: "recognized" },
        validFrom: "2020-01-01T00:00:00.000Z",
        validTo: null,
      },
    ]);
    const [created] = await listInstanceRelations(networkId);

    const updated = await updateInstanceRelation(networkId, created.id, {
      relationTypeId: "rel_officer_commands_org",
      sourceInstanceId: "officer-2",
      targetInstanceId: "organization-2",
      properties: { source: "manual", note: "人工纠正" },
      validFrom: "2021-02-03T00:00:00.000Z",
      validTo: "2025-06-07T00:00:00.000Z",
    });

    expect(updated).toMatchObject({
      id: created.id,
      relationTypeId: "rel_officer_commands_org",
      sourceInstanceId: "officer-2",
      targetInstanceId: "organization-2",
      properties: { source: "manual", note: "人工纠正" },
      manualEdited: true,
      sourceValues: {
        relationTypeId: "rel_officer_serves_org",
        sourceInstanceId: "officer-1",
        targetInstanceId: "organization-1",
        properties: { source: "recognized" },
      },
    });

    const restored = await restoreInstanceRelation(networkId, created.id);
    expect(restored).toMatchObject({
      id: created.id,
      relationTypeId: "rel_officer_serves_org",
      sourceInstanceId: "officer-1",
      targetInstanceId: "organization-1",
      properties: { source: "recognized" },
      manualEdited: false,
    });
    expect(restored?.sourceValues).toBeUndefined();
  });
});
