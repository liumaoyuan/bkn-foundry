export type EditableInstanceRelation = {
  relationTypeId: string;
  sourceTypeId: string;
  sourceInstanceId: string;
  targetTypeId: string;
  targetInstanceId: string;
  properties?: Record<string, unknown>;
  validFrom?: string | null;
  validTo?: string | null;
  manualEdited?: boolean;
  sourceValues?: EditableInstanceRelation;
};

export type InstanceRelationEdit = Partial<
  Pick<
    EditableInstanceRelation,
    | "relationTypeId"
    | "sourceTypeId"
    | "sourceInstanceId"
    | "targetTypeId"
    | "targetInstanceId"
    | "properties"
    | "validFrom"
    | "validTo"
  >
>;

export function applyInstanceRelationEdit(
  current: EditableInstanceRelation,
  patch: InstanceRelationEdit,
): EditableInstanceRelation {
  const sourceValues = current.sourceValues ?? {
    relationTypeId: current.relationTypeId,
    sourceTypeId: current.sourceTypeId,
    sourceInstanceId: current.sourceInstanceId,
    targetTypeId: current.targetTypeId,
    targetInstanceId: current.targetInstanceId,
    properties: current.properties ? { ...current.properties } : undefined,
    validFrom: current.validFrom ?? null,
    validTo: current.validTo ?? null,
    manualEdited: false,
  };
  return {
    ...current,
    ...patch,
    manualEdited: true,
    sourceValues,
  };
}

export function restoreInstanceRelation(
  current: EditableInstanceRelation,
): EditableInstanceRelation {
  if (!current.sourceValues) {
    return { ...current, manualEdited: false, sourceValues: undefined };
  }
  return {
    ...current.sourceValues,
    manualEdited: false,
    sourceValues: undefined,
  };
}
