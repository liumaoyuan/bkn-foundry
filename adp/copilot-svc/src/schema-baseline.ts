/**
 * Deterministic schema baseline (M1).
 *
 * The model is good at naming and descriptions, but unstable at deciding which table
 * is an object, which column is a property, and which foreign key is a relation.
 * This module derives all of that deterministically from the database schema:
 *
 *   tables -> roles (entity / transaction / detail / junction / code / log)
 *   entity/transaction/detail -> object types
 *   columns -> properties (mappedField keeps the original column name)
 *   foreign keys -> relations (child -> parent, or parent -> child for detail tables)
 *   junction tables -> N:N relations (no object type)
 *   code tables -> enum descriptions on the referencing foreign key property
 *   log tables -> ignored
 *
 * The LLM output is then used only as an *enrichment* (better names, descriptions,
 * actions and risks) applied onto the baseline; any object/property the model invents
 * outside the baseline is dropped and counted, so quality stays measurable.
 */

import { deriveActionsAndRisks, mapSqlType, slugName } from "./schema.js";
import type { Schema, SchemaColumn, SchemaTable } from "./schema.js";
import type {
  IrActionType,
  IrObjectType,
  IrProperty,
  IrPropertyType,
  IrRelation,
  IrRiskType,
  OntologyIr,
} from "./types/ir.js";

export type TableRole = "entity" | "transaction" | "detail" | "junction" | "code" | "log";

export type TableDecision = {
  table: string;
  role: TableRole;
  /** Object type id when the table becomes one. */
  object?: string;
  /** Human readable reason, used by logs and the quality report. */
  reason: string;
};

export type BaselineQuality = {
  tables: number;
  columns: number;
  foreignKeys: number;
  objects: number;
  properties: number;
  mappedProperties: number;
  mappedTables: number;
  objectCoverage: number;
  propertyCoverage: number;
  relationRecall: number;
  ungroundedRatio: number;
  demotedTables: number;
  ignoredTables: number;
  /** Objects created for tables that should be demoted/ignored (code / junction / log). */
  extraObjects: number;
};

export type SchemaBaseline = {
  ir: OntologyIr;
  decisions: TableDecision[];
  quality: BaselineQuality;
  questions: string[];
  summary: { objects: number; relations: number; demotedTables: number; ignoredTables: number };
};

const LOG_TABLE_PATTERN = /(^|_)(log|logs|audit|journal|history|trace|operation_record)($|_)/i;
const CONFIG_TABLE_PATTERN = /(^|_)(config|configs|setting|settings|param|params|option|options|sys_)($|_)/i;
const CODE_TABLE_NAME = /(^|_)(dict|dictionary|lookup|code|type|status|category|kind|enum)($|_)/i;
const TRANSACTION_TABLE_NAME =
  /(^|_)(order|record|event|txn|transaction|fault|alert|alarm|work|task|invoice|payment|ticket)($|_)/i;
const AUDIT_COLUMN = /^(create|created|update|updated|gmt_create|gmt_modified|create_time|update_time|creator|updater|del_flag|deleted|is_deleted|version|tenant_id|remark)$/i;
const NAME_COLUMN = /^(name|title|display_name|label|full_name|caption|名称|标题)$/i;
const CODE_COLUMN = /(_code|_no|_number|_key|code|编号|编码)$/i;
const TIMESTAMP_COLUMN = /(date|time|datetime|timestamp|created_at|updated_at|occurred_at|_at)$/i;
const STATUS_COLUMN = /(^|_)(status|state|stage|workflow_status)($|_)/i;
const LEVEL_COLUMN = /(^|_)(level|severity|priority|grade|risk_level)($|_)/i;

const MAX_OBJECTS = 200;
const MAX_PROPERTIES_PER_OBJECT = 60;

function lower(value: string): string {
  return value.trim().toLowerCase();
}

function isAuditColumn(name: string): boolean {
  return AUDIT_COLUMN.test(name);
}

function uniqueName(base: string, used: Set<string>): string {
  let candidate = base;
  let index = 2;
  while (used.has(candidate)) {
    candidate = `${base}_${index}`;
    index += 1;
  }
  used.add(candidate);
  return candidate;
}

function humanizeTableName(raw: string): string {
  const stripped = raw.replace(/^(t_|tb_|tbl_|dim_|fact_|ods_|dwd_|dws_)/i, "");
  return stripped || raw;
}

/** Classify a table into one of the six roles. Order matters: first match wins. */
export function classifyTableRole(table: SchemaTable, inboundFks = 0): TableRole {
  const name = lower(table.name);
  const columns = table.columns;
  const fks = table.foreignKeys;
  const fkColumns = new Set(fks.map((fk) => lower(fk.column)));
  const businessColumns = columns.filter((column) => !isAuditColumn(column.name));

  if (LOG_TABLE_PATTERN.test(name) || CONFIG_TABLE_PATTERN.test(name)) {
    return "log";
  }

  if (fks.length >= 2) {
    const covered = businessColumns.every(
      (column) => fkColumns.has(lower(column.name)) || column.primaryKey === true,
    );
    if (covered || businessColumns.length <= Math.max(2, fks.length)) {
      return "junction";
    }
  }

  const hasNameColumn = columns.some(
    (column) => NAME_COLUMN.test(lower(column.name)) || column.comment?.includes("名称") === true,
  );

  if (CODE_TABLE_NAME.test(name) && businessColumns.length <= 4 && fks.length <= 1) {
    return "code";
  }
  if (businessColumns.length <= 3 && hasNameColumn && inboundFks >= 2) {
    return "code";
  }

  if (fks.length === 1) {
    const fk = fks[0];
    const primary = columns.find((column) => column.primaryKey);
    const fkIsKey = lower(fk.column) === lower(primary?.name ?? "");
    const childNameHint = /(_item|_items|_detail|_details|_line|_lines|_sub|明细|子表)/.test(name);
    if ((fkIsKey || childNameHint) && businessColumns.length >= 3) {
      return "detail";
    }
  }

  if (TRANSACTION_TABLE_NAME.test(name)) {
    return "transaction";
  }

  const hasTimestamp = columns.some((column) => TIMESTAMP_COLUMN.test(lower(column.name)));
  const hasStatus = columns.some((column) => STATUS_COLUMN.test(lower(column.name)));
  if (hasTimestamp && hasStatus) {
    return "transaction";
  }

  return "entity";
}

function findPrimaryColumn(table: SchemaTable): SchemaColumn | undefined {
  return table.columns.find((column) => column.primaryKey);
}

function findDisplayColumn(table: SchemaTable): SchemaColumn | undefined {
  return (
    table.columns.find((column) => NAME_COLUMN.test(lower(column.name))) ??
    table.columns.find((column) => column.comment?.includes("名称") === true) ??
    table.columns.find((column) => CODE_COLUMN.test(lower(column.name)))
  );
}

function toIrType(raw: string): IrPropertyType {
  const mapped = mapSqlType(raw);
  if (mapped === "integer" || mapped === "number" || mapped === "boolean" || mapped === "datetime") {
    return mapped;
  }
  return "string";
}

function buildProperties(
  table: SchemaTable,
  codeByFkColumn: Map<string, SchemaTable>,
): { properties: IrProperty[]; propertyKeyByColumn: Map<string, string> } {
  const used = new Set<string>();
  const properties: IrProperty[] = [];
  const propertyKeyByColumn = new Map<string, string>();
  for (const column of table.columns.slice(0, MAX_PROPERTIES_PER_OBJECT)) {
    const name = uniqueName(slugName(column.name, "field"), used);
    const fk = table.foreignKeys.find((item) => lower(item.column) === lower(column.name));
    const codeTable = codeByFkColumn.get(lower(column.name));
    const baseDescription = column.comment?.trim();
    const enumHint = codeTable ? `枚举，取值来自 ${codeTable.name}` : undefined;
    const fkHint = fk ? `外键，引用 ${fk.refTable}.${fk.refColumn}` : undefined;
    const description = [baseDescription, enumHint ?? fkHint].filter(Boolean).join("；") || undefined;
    properties.push({
      name,
      displayName: column.comment?.trim() || column.name,
      type: toIrType(column.type),
      description,
      mappedField: column.name,
      ...(column.primaryKey ? {} : {}),
    });
    propertyKeyByColumn.set(lower(column.name), name);
  }
  return { properties, propertyKeyByColumn };
}

/**
 * Build the deterministic baseline IR from a schema. The result is *not* normalized
 * yet: callers must pass `ir` through `normalizeIr` (it already uses ids and property
 * names that survive slugification).
 */
export function buildSchemaBaseline(schema: Schema, networkName: string): SchemaBaseline {
  const decisions: TableDecision[] = [];
  const objects: IrObjectType[] = [];
  const relations: IrRelation[] = [];
  const questions: string[] = [];
  const usedObjectIds = new Set<string>();
  const objectByTable = new Map<string, IrObjectType>();
  const propertyKeyByTable = new Map<string, Map<string, string>>();

  const inboundByTable = new Map<string, number>();
  for (const table of schema.tables) {
    for (const fk of table.foreignKeys) {
      const key = lower(fk.refTable);
      inboundByTable.set(key, (inboundByTable.get(key) ?? 0) + 1);
    }
  }
  const inboundOf = (table: SchemaTable): number => inboundByTable.get(lower(table.name)) ?? 0;
  const codeTables = schema.tables.filter(
    (table) => classifyTableRole(table, inboundOf(table)) === "code",
  );
  const codeTableNames = new Set(codeTables.map((table) => lower(table.name)));
  const codeByFkColumn = new Map<string, SchemaTable>();
  for (const table of schema.tables) {
    for (const fk of table.foreignKeys) {
      if (codeTableNames.has(lower(fk.refTable))) {
        const code = codeTables.find((item) => lower(item.name) === lower(fk.refTable));
        if (code) codeByFkColumn.set(lower(fk.column), code);
      }
    }
  }

  for (const table of schema.tables) {
    if (objects.length >= MAX_OBJECTS) {
      questions.push(
        `识别出的业务对象较多，当前版本先保留最重要的 ${MAX_OBJECTS} 个，其余内容是否稍后再补充？`,
      );
      break;
    }
    const role = classifyTableRole(table, inboundOf(table));
    if (role === "log") {
      decisions.push({ table: table.name, role, reason: "日志/配置类表，默认忽略（可在表选择中保留）" });
      continue;
    }
    if (role === "code") {
      const referenced = schema.tables.some((other) =>
        other.foreignKeys.some((fk) => lower(fk.refTable) === lower(table.name)),
      );
      decisions.push({
        table: table.name,
        role,
        reason: referenced ? "码表，降级为引用方的枚举属性" : "码表且无人引用，忽略",
      });
      if (!referenced) {
        questions.push("有一类选项数据暂时没有关联到业务对象，是否需要保留？");
      }
      continue;
    }
    if (role === "junction") {
      decisions.push({
        table: table.name,
        role,
        reason: "两外键组成的关联表，转多对多关系（不建对象）",
      });
      continue;
    }

    const id = uniqueName(slugName(table.name, `object_${objects.length + 1}`), usedObjectIds);
    const { properties, propertyKeyByColumn } = buildProperties(table, codeByFkColumn);
    const primary = findPrimaryColumn(table);
    const primaryKey = primary ? propertyKeyByColumn.get(lower(primary.name)) : undefined;
    const displayColumn = findDisplayColumn(table);
    const displayKey = displayColumn
      ? propertyKeyByColumn.get(lower(displayColumn.name))
      : primaryKey;
    const object: IrObjectType = {
      id,
      name: table.comment?.trim() || humanizeTableName(table.name),
      description: table.comment?.trim() || `来自数据库表 ${table.name}`,
      sourceTable: table.name,
      properties,
      ...(primaryKey ? { primaryKey } : {}),
      ...(displayKey ? { displayKey } : {}),
    };
    objects.push(object);
    objectByTable.set(lower(table.name), object);
    propertyKeyByTable.set(lower(table.name), propertyKeyByColumn);
    decisions.push({
      table: table.name,
      role,
      object: id,
      reason:
        role === "detail"
          ? "明细/子表，建对象并生成组合关系"
          : role === "transaction"
            ? "事务表，建对象并生成行动/风险候选"
            : "实体表，建对象",
    });
  }

  for (const table of schema.tables) {
    const role = classifyTableRole(table, inboundOf(table));
    if (role === "junction") {
      const parents = table.foreignKeys
        .map((fk) => objectByTable.get(lower(fk.refTable)))
        .filter((item): item is IrObjectType => Boolean(item));
      if (parents.length >= 2) {
        const [left, right] = parents;
        relations.push({
          id: `${left.id}_${right.id}`,
          name: (table.comment?.trim() || `${left.name}与${right.name}关联`).slice(0, 24),
          source: left.id,
          target: right.id,
          description: `多对多，通过关联表 ${table.name} 连接`,
          cardinality: "N:N",
        });
      } else {
        questions.push("有一组关联记录暂时找不到对应的业务对象，这部分关系是否先保留？");
      }
      continue;
    }
    if (role === "code" || role === "log") continue;

    const child = objectByTable.get(lower(table.name));
    if (!child) continue;
    for (const fk of table.foreignKeys) {
      const parent = objectByTable.get(lower(fk.refTable));
      if (!parent || parent.id === child.id) continue;
      const sourceKey = propertyKeyByTable.get(lower(table.name))?.get(lower(fk.column));
      const targetKey = propertyKeyByTable.get(lower(fk.refTable))?.get(lower(fk.refColumn));
      const mapping =
        sourceKey && targetKey
          ? [{ sourceProperty: sourceKey, targetProperty: targetKey }]
          : undefined;
      const containment = role === "detail";
      relations.push({
        id: `${child.id}_${parent.id}`,
        name: containment ? `包含${child.name}`.slice(0, 24) : `属于${parent.name}`.slice(0, 24),
        source: containment ? parent.id : child.id,
        target: containment ? child.id : parent.id,
        description: containment
          ? `明细表 ${table.name} 归属于 ${parent.sourceTable ?? parent.id}`
          : `外键 ${table.name}.${fk.column} 引用 ${fk.refTable}.${fk.refColumn}`,
        cardinality: containment ? "1:N" : "N:1",
        ...(containment ? {} : mapping ? { mapping } : {}),
      });
    }
  }

  const governance = deriveActionsAndRisks(
    schema,
    objects.map((object) => ({
      id: object.id,
      name: object.name,
      sourceTable: object.sourceTable,
    })),
  );

  if (!schema.hasComments) {
    questions.push("这份数据没有业务说明，能否确认当前识别出的业务对象是否基本正确？");
  }
  const withoutPrimary = objects.filter((object) => !object.primaryKey).length;
  if (withoutPrimary > 0) {
    questions.push(
      `有 ${withoutPrimary} 个对象需要补充唯一编号，请确认每条记录应该用哪个业务信息来区分。`,
    );
  }
  const demoted = decisions.filter((decision) => decision.role === "code").length;
  if (demoted > 0) {
    questions.push(
      `有 ${demoted} 类选项值目前放在对象中，请确认这些选项是否需要单独管理。`,
    );
  }

  const ir: OntologyIr = {
    networkId: "",
    networkName,
    description: schema.hasComments ? undefined : "由数据库结构自动生成（无表/列注释）",
    objectTypes: objects,
    relations,
    actionTypes: governance.actionTypes as IrActionType[],
    riskTypes: governance.riskTypes as IrRiskType[],
  };

  const quality = computeBaselineQuality(ir, schema);
  return {
    ir,
    decisions,
    quality,
    questions,
    summary: {
      objects: objects.length,
      relations: relations.length,
      demotedTables: decisions.filter((decision) => decision.role === "code").length,
      ignoredTables: decisions.filter((decision) => decision.role === "log").length,
    },
  };
}

/** Compute coverage / recall style quality metrics for a baseline IR against the schema. */
export function computeBaselineQuality(ir: OntologyIr, schema: Schema): BaselineQuality {
  const inboundByTable = new Map<string, number>();
  for (const table of schema.tables) {
    for (const fk of table.foreignKeys) {
      const key = lower(fk.refTable);
      inboundByTable.set(key, (inboundByTable.get(key) ?? 0) + 1);
    }
  }
  const decisions = schema.tables.map((table) => ({
    table,
    role: classifyTableRole(table, inboundByTable.get(lower(table.name)) ?? 0),
  }));
  const businessRoles = new Set<TableRole>(["entity", "transaction", "detail", "junction", "code"]);
  const businessTables = decisions.filter((item) => businessRoles.has(item.role));
  const codeTables = decisions.filter((item) => item.role === "code");

  const expectedRoles = new Set<TableRole>(["entity", "transaction", "detail"]);
  const expectedTables = decisions.filter((item) => expectedRoles.has(item.role));
  const expectedNames = new Set(expectedTables.map((item) => lower(item.table.name)));
  const objectsOnExpectedTables = ir.objectTypes.filter(
    (object) => Boolean(object.sourceTable) && expectedNames.has(lower(object.sourceTable ?? "")),
  );
  const extraObjects = ir.objectTypes.filter(
    (object) => Boolean(object.sourceTable) && !expectedNames.has(lower(object.sourceTable ?? "")),
  ).length;
  const properties = objectsOnExpectedTables.flatMap((object) => object.properties);
  const mappedProperties = properties.filter((property) => Boolean(property.mappedField)).length;
  const mappedTables = objectsOnExpectedTables.length;

  const foreignKeys = businessTables.reduce((total, item) => total + item.table.foreignKeys.length, 0);
  const codeTableNames = new Set(codeTables.map((item) => lower(item.table.name)));
  const nonCodeFks = businessTables
    .filter((item) => item.role !== "junction")
    .reduce(
      (total, item) =>
        total + item.table.foreignKeys.filter((fk) => !codeTableNames.has(lower(fk.refTable))).length,
      0,
    );
  const junctionFks = businessTables
    .filter((item) => item.role === "junction")
    .reduce((total, item) => total + item.table.foreignKeys.length, 0);
  const mappedRelations = ir.relations.filter(
    (relation) => relation.mapping !== undefined && relation.mapping.length > 0,
  ).length;
  const junctionRelations = ir.relations.filter(
    (relation) => relation.cardinality === "N:N" && !relation.mapping,
  ).length;
  const coveredRelations = mappedRelations + junctionRelations * 2;
  const relationTotal = nonCodeFks + junctionFks;

  const referencedCodeTables = new Set<string>();
  for (const item of businessTables) {
    for (const fk of item.table.foreignKeys) {
      if (codeTableNames.has(lower(fk.refTable))) referencedCodeTables.add(lower(fk.refTable));
    }
  }
  const columns = expectedTables.reduce((total, item) => total + item.table.columns.length, 0);
  const ratio = (numerator: number, denominator: number): number =>
    denominator <= 0 ? 1 : Math.round((numerator / denominator) * 1000) / 1000;

  return {
    tables: businessTables.length,
    columns,
    foreignKeys,
    objects: objectsOnExpectedTables.length,
    properties: properties.length,
    mappedProperties,
    mappedTables,
    objectCoverage: ratio(objectsOnExpectedTables.length, expectedTables.length),
    propertyCoverage: ratio(mappedProperties, columns),
    relationRecall: ratio(coveredRelations, relationTotal),
    ungroundedRatio: ratio(properties.length - mappedProperties, properties.length),
    demotedTables: codeTables.length,
    ignoredTables: decisions.filter((item) => item.role === "log").length,
    extraObjects,
  };
}

type RawIrLike = {
  objectTypes?: unknown;
  relations?: unknown;
  actionTypes?: unknown;
  riskTypes?: unknown;
  description?: unknown;
};

type RawObjectLike = {
  id?: unknown;
  name?: unknown;
  description?: unknown;
  tags?: unknown;
  sourceTable?: unknown;
  properties?: unknown;
};

type RawPropertyLike = {
  name?: unknown;
  displayName?: unknown;
  description?: unknown;
  mappedField?: unknown;
};

function asStringArray(value: unknown): string[] {
  return Array.isArray(value)
    ? value.map((item) => String(item ?? "").trim()).filter(Boolean)
    : [];
}

/**
 * Merge model enrichment (names/descriptions/actions/risks) onto the deterministic
 * baseline. Structure always comes from the baseline: any object/property id that is
 * not part of it is dropped and counted as out of scope.
 */
export function mergeLlmEnrichment(
  baseline: OntologyIr,
  llmIr: unknown,
): { ir: OntologyIr; dropped: number } {
  if (!llmIr || typeof llmIr !== "object") return { ir: baseline, dropped: 0 };
  const llm = llmIr as RawIrLike;
  const llmObjects = Array.isArray(llm.objectTypes) ? llm.objectTypes : [];
  let dropped = 0;

  const objects = baseline.objectTypes.map((object) => {
    const match = llmObjects.find((raw) => {
      const item = raw as RawObjectLike;
      const id = String(item.id ?? "").trim();
      const table = String(item.sourceTable ?? "").trim();
      return (
        id === object.id ||
        (table && object.sourceTable && lower(table) === lower(object.sourceTable))
      );
    }) as RawObjectLike | undefined;
    if (!match) return object;

    const llmProperties = Array.isArray(match.properties) ? match.properties : [];
    const properties = object.properties.map((property) => {
      const hit = llmProperties.find((raw) => {
        const item = raw as RawPropertyLike;
        const name = String(item.name ?? "").trim();
        const mapped = String(item.mappedField ?? "").trim();
        return (
          name === property.name ||
          (mapped && property.mappedField && lower(mapped) === lower(property.mappedField))
        );
      }) as RawPropertyLike | undefined;
      if (!hit) return property;
      const displayName = String(hit.displayName ?? "").trim();
      const description = String(hit.description ?? "").trim();
      return {
        ...property,
        ...(displayName && displayName !== property.name ? { displayName } : {}),
        ...(description ? { description } : {}),
      };
    });

    const name = String(match.name ?? "").trim();
    const description = String(match.description ?? "").trim();
    const tags = asStringArray(match.tags);
    return {
      ...object,
      ...(name ? { name } : {}),
      ...(description ? { description } : {}),
      ...(tags.length > 0 ? { tags } : {}),
      properties,
    };
  });

  const baselineIds = new Set(baseline.objectTypes.map((object) => object.id));
  for (const raw of llmObjects) {
    const item = raw as RawObjectLike;
    const id = String(item.id ?? "").trim();
    if (!baselineIds.has(id)) dropped += 1;
  }

  const llmActions = Array.isArray(llm.actionTypes) ? (llm.actionTypes as IrActionType[]) : [];
  const llmRisks = Array.isArray(llm.riskTypes) ? (llm.riskTypes as IrRiskType[]) : [];
  const actions = llmActions.filter((action) => baselineIds.has(action.boundObject));
  const risks = llmRisks.filter((risk) => typeof risk.name === "string" && risk.name.trim());

  return {
    ir: {
      ...baseline,
      objectTypes: objects,
      ...(actions.length > 0 ? { actionTypes: actions } : {}),
      ...(risks.length > 0 ? { riskTypes: risks } : {}),
    },
    dropped,
  };
}

/** One line for logs / API payloads. */
export function describeBaseline(baseline: SchemaBaseline): string {
  const { quality } = baseline;
  return `基线：${quality.objects} 对象 / ${baseline.summary.relations} 关系，表覆盖 ${(quality.objectCoverage * 100).toFixed(0)}%，关系召回 ${(quality.relationRecall * 100).toFixed(0)}%，无证据属性 ${(quality.ungroundedRatio * 100).toFixed(0)}%`;
}
