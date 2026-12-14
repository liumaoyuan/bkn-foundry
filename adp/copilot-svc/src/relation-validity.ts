export type RelationValidityInput = {
  validFromProperty?: string | null;
  validToProperty?: string | null;
};

export type StoredRelationValidity = {
  relationTypeId: string;
  validFromProperty: string;
  validToProperty: string;
};

export function normalizeRelationValidity(
  input: RelationValidityInput,
): Omit<StoredRelationValidity, "relationTypeId"> {
  return {
    validFromProperty: String(input.validFromProperty ?? "").trim(),
    validToProperty: String(input.validToProperty ?? "").trim(),
  };
}

export function mergeRelationValidityMappings<
  T extends { id: string; validFromProperty?: string; validToProperty?: string },
>(relations: T[], stored: StoredRelationValidity[]): T[] {
  const validityByRelation = new Map(
    stored.map((item) => [
      item.relationTypeId,
      {
        validFromProperty: item.validFromProperty,
        validToProperty: item.validToProperty,
      },
    ]),
  );
  return relations.map((relation) => {
    const validity = validityByRelation.get(relation.id);
    return {
      ...relation,
      validFromProperty: validity?.validFromProperty ?? "",
      validToProperty: validity?.validToProperty ?? "",
    };
  });
}
