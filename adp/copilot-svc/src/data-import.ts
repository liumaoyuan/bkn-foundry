import { createHash } from "node:crypto";
import { readFileSync, writeFileSync, existsSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";

import { extractRecords } from "./extract.js";
import {
  mergeRelationValidityMappings,
  normalizeRelationValidity,
  type RelationValidityInput,
} from "./relation-validity.js";
import {
  listStoredRelationValidity,
  saveStoredRelationValidity,
} from "./relation-validity-store.js";

/**
 * 数据导入（知识网络「导入数据」功能）：
 * - 数据源：平台「数据入库」产出的数据集（tabular/document，记录为 JSON payload）
 * - 处理：字段画像 -> 映射到本体对象类型/属性 -> 类型转换/校验 -> 生成实例文档
 * - 落地：在平台创建 dataset 资源（catalog_id = data-ingestion）-> 写入文档 -> 绑定对象类型 data_source
 */

const DATA_BASE = (
  process.env.COPILOT_DATA_INGESTION_URL ?? "http://data-ingestion:8000"
).replace(/\/+$/, "");
const GATEWAY_BASE = (
  process.env.COPILOT_PLATFORM_GATEWAY_URL ?? "http://gateway"
).replace(/\/+$/, "");
const HISTORY_PATH =
  process.env.COPILOT_IMPORT_HISTORY_PATH ??
  resolve(process.cwd(), "data", "data-imports.json");
const MAX_RECORDS = Number(process.env.COPILOT_IMPORT_MAX_RECORDS ?? 20000);
const DATASET_CATALOG_ID =
  process.env.COPILOT_DATASET_CATALOG_ID ?? "copilot_import_catalog";

export type DataSpace = {
  id: string;
  name: string;
  databaseLabel: string;
  isDefault: boolean;
};

export type DataDataset = {
  id: string;
  name: string;
  dataType: string;
  description: string;
  recordCount: number;
  targetTable: string;
  lastIngestedAt?: string;
  tableCount?: number;
  defaultTableId?: string;
  tables?: DataTable[];
};

export type DataTable = {
  id: string;
  datasetId: string;
  displayName: string;
  slug: string;
  isDefault: boolean;
  tableType: string;
  schemaSignature: string;
  fieldSchema: Array<Record<string, unknown>>;
  recordCount: number;
  currentVersionNumber: number;
  tableRevision: number;
};

export type ReportGraphSource = {
  id: string;
  name: string;
  description: string;
  reportCount: number;
  currentVersionNumber: number;
  updatedAt?: string;
};

export type ReportGraphRecordType = "entity" | "assertion" | "event";

export type ImportFieldProfile = {
  name: string;
  type: "string" | "number" | "boolean" | "datetime" | "array" | "object";
  distinctCount: number;
  nullRate: number;
  samples: string[];
};

export type DatasetProfile = {
  dataset: DataDataset;
  total: number;
  sampled: number;
  fields: ImportFieldProfile[];
};

export type FieldMapping = {
  sourceColumn: string;
  propertyName: string;
  type: "string" | "number" | "boolean" | "datetime";
  fixedValue?: string;
};

export type ObjectMapping = {
  objectTypeId: string;
  objectTypeName: string;
  primaryKeyColumn?: string;
  fields: FieldMapping[];
};

/**
 * Resolves the physical field used by an object property when binding an
 * imported resource. A generated table uses the single business primary key
 * as its physical key, while the object model may also expose a synthetic
 * `id` property.
 */
export type ImportRoutingMode = "single" | "project";

export type ImportMapping = {
  identityMode?: "system" | "business";
  /**
   * single: one source row writes to at most one object type.
   * project: a wide row can write one instance to each independently matched
   * object type. The mode is explicit so imports never guess from overlap.
   */
  routingMode?: ImportRoutingMode;
  objects: ObjectMapping[];
};

export type ImportWriteMode = "replace" | "upsert";

export type ImportWatermark = { field: string; value?: string };

export type ImportOptions = {
  writeMode?: ImportWriteMode;
  watermark?: ImportWatermark;
  sheetName?: string;
  tableId?: string;
  /** 原始行号（从 0 开始）→ 剔除不写入。 */
  excludeIndexes?: number[];
  /** 原始行号 → 覆盖单元格（列名 → 新值），写入前应用。 */
  overrides?: Record<number, Record<string, unknown>>;
};

export function applyImportRowEdits(
  items: Array<Record<string, unknown>>,
  options: Pick<ImportOptions, "excludeIndexes" | "overrides"> = {},
): Array<Record<string, unknown>> {
  const excluded = new Set(options.excludeIndexes ?? []);
  const overrides = options.overrides ?? {};
  return items.flatMap((item, index) => {
    if (excluded.has(index)) return [];
    const patch = overrides[index];
    return [patch ? { ...item, ...patch } : item];
  });
}

export type TransformIssue = { row: number; field?: string; message: string };

export type TransformResult = {
  documents: Record<string, Array<Record<string, unknown>>>;
  issues: TransformIssue[];
  stats: {
    rows: number;
    documents: number;
    skipped: number;
    issueCount: number;
    deduped?: number;
    byObjectType?: Record<string, number>;
    skippedReasons?: Record<string, number>;
  };
};

export type RelationEdgeSample = { sourceId: string; targetId: string };

export type ReportRelation = {
  relationTypeId: string;
  relationTypeName: string;
  sourceObjectTypeId: string;
  targetObjectTypeId: string;
  edgeCount: number;
  samples: RelationEdgeSample[];
  note?: string;
};

export type ImportReport = {
  ok: boolean;
  networkId: string;
  datasetId: string;
  startedAt: string;
  finishedAt: string;
  elapsedMs: number;
  objects: Array<{
    objectTypeId: string;
    objectTypeName: string;
    resourceId?: string;
    resourceName?: string;
    storageKind?: ImportTargetKind;
    resourceCreated?: boolean;
    written: number;
    failed: number;
    bound: boolean;
    watermark?: string;
    error?: string;
  }>;
  relations?: ReportRelation[];
  issues: TransformIssue[];
  writeMode?: ImportWriteMode;
  watermark?: ImportWatermark;
  sourceLabel?: string;
  sourceKind?: "file" | "dataset" | "table" | "report_graph";
  sourceName?: string;
  routingMode?: ImportRoutingMode;
  routing?: {
    total: number;
    assigned: number;
    skipped: number;
    byObjectType: Record<string, number>;
    skippedReasons?: Record<string, number>;
    deduped?: number;
  };
  mappingSummary?: Array<{
    objectTypeId: string;
    objectTypeName: string;
    primaryKeyProperty?: string;
    fields: Array<{
      sourceColumn: string;
      propertyName: string;
      type?: string;
    }>;
  }>;
  error?: string;
};

function authHeaders(token: string): Record<string, string> {
  return { authorization: `Bearer ${token}` };
}

async function getJson<T>(
  url: string,
  token: string,
  timeoutMs = 60000,
  extraHeaders: Record<string, string> = {},
): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      headers: { ...authHeaders(token), ...extraHeaders },
      signal: controller.signal,
    });
    const text = await res.text();
    if (!res.ok) {
      throw new Error(
        `GET ${url} 失败（HTTP ${res.status}）：${text.slice(0, 300)}`,
      );
    }
    return JSON.parse(text) as T;
  } finally {
    clearTimeout(timer);
  }
}

async function sendJson<T>(
  method: "POST" | "PUT",
  url: string,
  token: string,
  body: unknown,
  timeoutMs = 60000,
): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method,
      headers: { ...authHeaders(token), "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    const text = await res.text();
    if (!res.ok) {
      throw new Error(
        `${method} ${url} 失败（HTTP ${res.status}）：${text.slice(0, 300)}`,
      );
    }
    return text ? (JSON.parse(text) as T) : ({} as T);
  } finally {
    clearTimeout(timer);
  }
}

export async function listDataSpaces(token: string): Promise<DataSpace[]> {
  const raw = await getJson<Array<Record<string, unknown>>>(
    `${DATA_BASE}/api/spaces`,
    token,
    20000,
  );
  return (Array.isArray(raw) ? raw : []).map((item) => ({
    id: String(item.id ?? ""),
    name: String(item.name ?? item.id ?? ""),
    databaseLabel: String(item.database_label ?? ""),
    isDefault: Boolean(item.is_default),
  }));
}

export async function listDataDatasets(
  token: string,
  spaceId: string,
): Promise<DataDataset[]> {
  const url = `${DATA_BASE}/api/datasets?space_id=${encodeURIComponent(spaceId)}`;
  const raw = await getJson<Array<Record<string, unknown>>>(url, token, 30000);
  return (Array.isArray(raw) ? raw : []).map(mapDataDataset);
}

export async function listReportGraphs(
  token: string,
  spaceId: string,
): Promise<ReportGraphSource[]> {
  const raw = await getJson<Array<Record<string, unknown>>>(
    `${DATA_BASE}/api/report-graph/graph-collections`,
    token,
    30000,
    { "x-data-ingestion-space": spaceId },
  );
  return (Array.isArray(raw) ? raw : [])
    .map((item) => ({
      id: String(item.id ?? ""),
      name: String(item.name ?? item.id ?? ""),
      description: String(item.description ?? ""),
      reportCount: Number(item.report_count ?? 0),
      currentVersionNumber: Number(item.current_version_number ?? 0),
      updatedAt: item.updated_at ? String(item.updated_at) : undefined,
    }))
    .filter((item) => item.id)
    .sort((left, right) =>
      String(right.updatedAt ?? "").localeCompare(String(left.updatedAt ?? "")),
    );
}

const REPORT_GRAPH_ENDPOINTS: Record<ReportGraphRecordType, string> = {
  entity: "entities",
  assertion: "assertions",
  event: "events",
};

export const REPORT_GRAPH_RECORD_LABELS: Record<
  ReportGraphRecordType,
  string
> = {
  entity: "实体",
  assertion: "关系事实",
  event: "事件",
};

function reportGraphValue(value: unknown): unknown {
  if (
    value === null ||
    value === undefined ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "boolean"
  ) {
    return value;
  }
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

function numericTuple(value: unknown): number[] {
  if (!Array.isArray(value)) return [];
  const numbers = value.map((item) => Number(item));
  return numbers.every((item) => Number.isFinite(item)) ? numbers : [];
}

export function normalizeReportGraphRecord(
  raw: Record<string, unknown>,
  recordType: ReportGraphRecordType,
  graphId: string,
): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (["attributes", "participants", "evidence", "roles"].includes(key)) {
      continue;
    }
    output[key] = reportGraphValue(value);
  }

  const attributes = raw.attributes;
  if (attributes && typeof attributes === "object" && !Array.isArray(attributes)) {
    for (const [key, value] of Object.entries(
      attributes as Record<string, unknown>,
    )) {
      output[key] = reportGraphValue(value);
    }
    output.attributes_json = JSON.stringify(attributes);
  }

  const attributeRecord =
    attributes && typeof attributes === "object" && !Array.isArray(attributes)
      ? (attributes as Record<string, unknown>)
      : {};
  const centroid = numericTuple(attributeRecord.centroid);
  if (centroid.length >= 2) {
    output.centroid_longitude = centroid[0];
    output.centroid_latitude = centroid[1];
  }
  const bbox = numericTuple(attributeRecord.bbox);
  if (bbox.length >= 4) {
    output.bbox_min_longitude = bbox[0];
    output.bbox_min_latitude = bbox[1];
    output.bbox_max_longitude = bbox[2];
    output.bbox_max_latitude = bbox[3];
  }

  const participants = Array.isArray(raw.participants) ? raw.participants : [];
  if (participants.length > 0) {
    output.participants_json = JSON.stringify(participants);
    output.participant_names = participants
      .map((item) =>
        item && typeof item === "object"
          ? String((item as Record<string, unknown>).name ?? "")
          : String(item ?? ""),
      )
      .filter(Boolean)
      .join("、");
  }

  const roles = Array.isArray(raw.roles) ? raw.roles : [];
  if (roles.length > 0) output.roles_json = JSON.stringify(roles);

  const evidence = Array.isArray(raw.evidence) ? raw.evidence : [];
  if (evidence.length > 0) {
    output.evidence_json = JSON.stringify(evidence);
    output.evidence_count = evidence.length;
    output.evidence_quote = evidence
      .map((item) =>
        item && typeof item === "object"
          ? String((item as Record<string, unknown>).quote ?? "")
          : "",
      )
      .filter(Boolean)
      .join("；");
  }

  output.record_type = recordType;
  output.source_graph_id = graphId;
  const stableText = String(
    raw.id ?? raw.entity_id ?? raw.assertion_id ?? raw.event_id ?? "",
  ).trim();
  if (stableText) {
    output.__stable_record_id = stableText;
    if (recordType === "entity" && !output.entity_id) output.entity_id = stableText;
    if (recordType === "assertion" && !output.assertion_id) {
      output.assertion_id = stableText;
    }
    if (recordType === "event" && !output.event_id) output.event_id = stableText;
  }
  if (recordType === "event") {
    if (output.height_limit === undefined && output.height !== undefined) {
      output.height_limit = output.height;
    }
    if (output.area_name === undefined && output.location_name !== undefined) {
      output.area_name = output.location_name;
    }
  }
  return output;
}

export async function fetchReportGraphRecordPage(
  token: string,
  spaceId: string,
  graphId: string,
  recordType: ReportGraphRecordType,
  page = 1,
  pageSize = 200,
): Promise<{ total: number; items: Array<Record<string, unknown>> }> {
  const endpoint = REPORT_GRAPH_ENDPOINTS[recordType];
  if (!endpoint) throw new Error("不支持的报文图谱记录类型");
  const raw = await getJson<{
    total?: number;
    entries?: Array<Record<string, unknown>>;
  }>(
    `${DATA_BASE}/api/report-graph/${endpoint}?page=${page}&page_size=${Math.min(
      Math.max(pageSize, 1),
      200,
    )}&status=all&graph_id=${encodeURIComponent(graphId)}`,
    token,
    60000,
    {
      "x-data-ingestion-space": spaceId,
      "x-data-ingestion-graph": graphId,
    },
  );
  const entries = Array.isArray(raw.entries) ? raw.entries : [];
  return {
    total: Number(raw.total ?? entries.length),
    items: entries.map((item) =>
      normalizeReportGraphRecord(item, recordType, graphId),
    ),
  };
}

export async function collectReportGraphRecords(
  token: string,
  spaceId: string,
  graphId: string,
  recordType: ReportGraphRecordType,
  maxRecords = MAX_RECORDS,
): Promise<Array<Record<string, unknown>>> {
  const collected: Array<Record<string, unknown>> = [];
  for (let page = 1; page <= 100; page += 1) {
    const chunk = await fetchReportGraphRecordPage(
      token,
      spaceId,
      graphId,
      recordType,
      page,
      200,
    );
    if (chunk.items.length === 0) break;
    collected.push(...chunk.items);
    if (collected.length >= maxRecords) break;
    if (chunk.total > 0 && page * 200 >= chunk.total) break;
  }
  return collected.slice(0, maxRecords);
}

export function mapDataDataset(
  item: Record<string, unknown>,
): DataDataset {
  const id = String(item.id ?? "");
  const name = String(item.name ?? "");
  const recordCount = Number(item.record_count ?? 0);
  const targetTable = String(item.target_table ?? "");
  const rawTables = Array.isArray(item.tables)
    ? item.tables
        .filter(
          (table): table is Record<string, unknown> =>
            typeof table === "object" && table !== null,
        )
        .map((table) => ({
          id: String(table.id ?? ""),
          datasetId: String(table.dataset_id ?? id),
          displayName: String(table.display_name ?? table.name ?? table.id ?? ""),
          slug: String(table.slug ?? table.id ?? ""),
          isDefault: Boolean(table.is_default ?? table.isDefault),
          tableType: String(table.table_type ?? table.tableType ?? "table"),
          schemaSignature: String(
            table.schema_signature ?? table.schemaSignature ?? "",
          ),
          fieldSchema: Array.isArray(table.field_schema)
            ? (table.field_schema as Array<Record<string, unknown>>)
            : Array.isArray(table.fieldSchema)
              ? (table.fieldSchema as Array<Record<string, unknown>>)
              : [],
          recordCount: Number(table.record_count ?? table.recordCount ?? 0),
          currentVersionNumber: Number(
            table.current_version_number ?? table.currentVersionNumber ?? 1,
          ),
          tableRevision: Number(table.table_revision ?? table.tableRevision ?? 1),
        }))
        .filter((table) => table.id)
    : [];
  const tables: DataTable[] = rawTables.length
    ? rawTables
    : [
        {
          id,
          datasetId: id,
          displayName: name,
          slug: targetTable || id,
          isDefault: true,
          tableType: "table",
          schemaSignature: "",
          fieldSchema: [],
          recordCount,
          currentVersionNumber: 1,
          tableRevision: 1,
        },
      ];
  const defaultTableId =
    String(item.default_table_id ?? item.defaultTableId ?? "") ||
    tables.find((table) => table.isDefault)?.id ||
    tables[0]?.id ||
    "";
  return {
    id,
    name,
    dataType: String(item.data_type ?? ""),
    description: String(item.description ?? ""),
    recordCount,
    targetTable,
    lastIngestedAt: item.last_ingested_at
      ? String(item.last_ingested_at)
      : undefined,
    tableCount: Number(item.table_count ?? tables.length),
    defaultTableId,
    tables,
  };
}

export async function listDatasetTables(
  token: string,
  spaceId: string,
  datasetId: string,
): Promise<DataTable[]> {
  const raw = await getJson<Array<Record<string, unknown>>>(
    `${DATA_BASE}/api/datasets/${encodeURIComponent(datasetId)}/tables?space_id=${encodeURIComponent(spaceId)}`,
    token,
    30000,
  );
  return (Array.isArray(raw) ? raw : []).map((record) => ({
    id: String(record.id ?? ""),
    datasetId: String(record.dataset_id ?? ""),
    displayName: String(record.display_name ?? ""),
    slug: String(record.slug ?? ""),
    isDefault: Boolean(record.is_default),
    tableType: String(record.table_type ?? ""),
    schemaSignature: String(record.schema_signature ?? ""),
    fieldSchema: Array.isArray(record.field_schema)
      ? (record.field_schema as Array<Record<string, unknown>>)
      : [],
    recordCount: Number(record.record_count ?? 0),
    currentVersionNumber: Number(record.current_version_number ?? 0),
    tableRevision: Number(record.table_revision ?? 0),
  }));
}

/**
 * 旧版单表数据集没有原生 table id；兼容映射会用 datasetId 充当隐式 table id。
 * 数据接口只接受真实 table id，因此这种隐式 id 应回退到数据集级记录接口。
 */
export function resolveDatasetTableId(
  datasetId: string,
  tableId?: string,
): string {
  const requested = String(tableId ?? "").trim();
  return requested && requested !== datasetId ? requested : "";
}

function normalizeRecord(
  raw: Record<string, unknown>,
): Record<string, unknown> {
  const payload = raw.payload;
  let flattened: Record<string, unknown> | null = null;
  if (payload && typeof payload === "object" && !Array.isArray(payload)) {
    flattened = payload as Record<string, unknown>;
  } else if (typeof payload === "string" && payload.trim().startsWith("{")) {
    try {
      const parsed = JSON.parse(payload);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed))
        flattened = parsed as Record<string, unknown>;
    } catch {
      flattened = null;
    }
  }
  const normalized = flattened ? { ...flattened } : { ...raw };
  const stableRecordId =
    raw.stable_record_id === null || raw.stable_record_id === undefined
      ? ""
      : String(raw.stable_record_id);
  if (stableRecordId) normalized.__stable_record_id = stableRecordId;
  return normalized;
}

export async function fetchDatasetRecords(
  token: string,
  spaceId: string,
  datasetId: string,
  page = 1,
  pageSize = 200,
  tableId = "",
): Promise<{ total: number; items: Array<Record<string, unknown>> }> {
  const effectiveTableId = resolveDatasetTableId(datasetId, tableId);
  const url = effectiveTableId
    ? `${DATA_BASE}/api/datasets/${encodeURIComponent(datasetId)}/tables/${encodeURIComponent(effectiveTableId)}/records?space_id=${encodeURIComponent(spaceId)}&page=${page}&page_size=${Math.min(pageSize, 200)}`
    : `${DATA_BASE}/api/datasets/${encodeURIComponent(datasetId)}/records?space_id=${encodeURIComponent(
        spaceId,
      )}&page=${page}&page_size=${Math.min(pageSize, 200)}`;
  const raw = await getJson<{
    total?: number;
    items?: Array<Record<string, unknown>>;
  }>(url, token, 60000);
  const items = (Array.isArray(raw.items) ? raw.items : []).map((item) =>
    normalizeRecord(item),
  );
  return { total: Number(raw.total ?? 0), items };
}

export const SHEET_NAME_KEY = "__sheet_name";

export type DatasetSheetInfo = {
  name: string;
  index: number;
  rowCount: number;
  columns: string[];
};

function sheetNameOf(item: Record<string, unknown>): string {
  const value = item[SHEET_NAME_KEY];
  return typeof value === "string" && value.trim() ? value.trim() : "";
}

export function filterRecordsBySheet(
  items: Array<Record<string, unknown>>,
  sheetName?: string,
): Array<Record<string, unknown>> {
  if (!sheetName) return items;
  return items.filter((item) => sheetNameOf(item) === sheetName);
}

export async function collectDatasetRecords(
  token: string,
  spaceId: string,
  datasetId: string,
  options: { sheetName?: string; tableId?: string; maxRecords?: number } = {},
): Promise<Array<Record<string, unknown>>> {
  const limit = options.maxRecords ?? MAX_RECORDS;
  const collected: Array<Record<string, unknown>> = [];
  for (let page = 1; page <= 100; page += 1) {
    const chunk = await fetchDatasetRecords(
      token,
      spaceId,
      datasetId,
      page,
      200,
      options.tableId,
    );
    if (chunk.items.length === 0) break;
    collected.push(...filterRecordsBySheet(chunk.items, options.sheetName));
    if (collected.length >= limit) break;
    if (chunk.total > 0 && page * 200 >= chunk.total) break;
  }
  return collected.slice(0, limit);
}

export async function listDatasetSheets(
  token: string,
  spaceId: string,
  datasetId: string,
): Promise<DatasetSheetInfo[]> {
  const items = await collectDatasetRecords(token, spaceId, datasetId);
  const grouped = new Map<string, { rowCount: number; columns: Set<string> }>();
  for (const item of items) {
    const name = sheetNameOf(item);
    const entry = grouped.get(name) ?? {
      rowCount: 0,
      columns: new Set<string>(),
    };
    entry.rowCount += 1;
    for (const [key, value] of Object.entries(item)) {
      if (key.startsWith("__")) continue;
      if (value === null || value === undefined || value === "") continue;
      entry.columns.add(key);
    }
    grouped.set(name, entry);
  }
  return [...grouped.entries()].map(([name, entry], index) => ({
    name,
    index,
    rowCount: entry.rowCount,
    columns: [...entry.columns],
  }));
}

export async function listDatasetTablesAsSheets(
  token: string,
  spaceId: string,
  datasetId: string,
): Promise<DatasetSheetInfo[]> {
  const tables = await listDatasetTables(token, spaceId, datasetId);
  return tables.map((table, index) => ({
    name: table.displayName,
    index,
    rowCount: table.recordCount,
    columns: table.fieldSchema
      .map((field) => String(field.name ?? ""))
      .filter(Boolean),
  }));
}

function inferValueType(values: unknown[]): ImportFieldProfile["type"] {
  let numbers = 0;
  let dates = 0;
  let booleans = 0;
  let arrays = 0;
  let objects = 0;
  let filled = 0;
  for (const value of values) {
    if (value === null || value === undefined || value === "") continue;
    filled += 1;
    if (Array.isArray(value)) {
      arrays += 1;
      continue;
    }
    if (typeof value === "object") {
      objects += 1;
      continue;
    }
    const text = String(value).trim();
    if (/^-?\d+(\.\d+)?$/.test(text)) numbers += 1;
    else if (
      /^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?(?:Z|[+-]\d{2}:\d{2})?$/.test(
        text,
      )
    )
      dates += 1;
    else if (/^(true|false|是|否|yes|no)$/i.test(text)) booleans += 1;
  }
  const base = Math.max(filled, 1);
  if (arrays / base > 0.3) return "array";
  if (objects / base > 0.3) return "object";
  if (numbers / base > 0.8) return "number";
  if (dates / base > 0.8) return "datetime";
  if (booleans / base > 0.8) return "boolean";
  return "string";
}

export function profileRecords(
  items: Array<Record<string, unknown>>,
): ImportFieldProfile[] {
  const fieldNames: string[] = [];
  const seen = new Set<string>();
  for (const item of items) {
    for (const key of Object.keys(item)) {
      if (key === "dataset_id") continue;
      if (key.startsWith("__")) continue;
      if (seen.has(key)) continue;
      seen.add(key);
      fieldNames.push(key);
    }
  }
  return fieldNames.map((name) => {
    const values = items.map((item) => item[name]);
    const filled = values.filter(
      (value) => value !== null && value !== undefined && value !== "",
    );
    const distinct = new Set(filled.map((value) => JSON.stringify(value)));
    return {
      name,
      type: inferValueType(values),
      distinctCount: distinct.size,
      nullRate: items.length === 0 ? 0 : 1 - filled.length / items.length,
      samples: filled
        .slice(0, 3)
        .map((value) =>
          typeof value === "string" ? value : JSON.stringify(value),
        )
        .slice(0, 3),
    };
  });
}

export async function profileDataset(
  token: string,
  spaceId: string,
  dataset: DataDataset,
  pageSize = 200,
  tableId = "",
): Promise<DatasetProfile> {
  const page = await fetchDatasetRecords(
    token,
    spaceId,
    dataset.id,
    1,
    pageSize,
    tableId,
  );
  return {
    dataset,
    total: page.total,
    sampled: page.items.length,
    fields: profileRecords(page.items),
  };
}

function coerceValue(value: unknown, type: FieldMapping["type"]): unknown {
  if (value === null || value === undefined || value === "") return null;
  switch (type) {
    case "number": {
      const parsed =
        typeof value === "number"
          ? value
          : Number(String(value).replace(/,/g, "").trim());
      return Number.isFinite(parsed) ? parsed : null;
    }
    case "boolean": {
      const text = String(value).trim().toLowerCase();
      return ["true", "1", "yes", "是", "y"].includes(text);
    }
    case "datetime": {
      const text = String(value).trim();
      if (!text) return null;
      const normalized = text.replace(/[./]/g, "-").replace(" ", "T");
      const parsed = new Date(normalized);
      return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString();
    }
    default:
      return String(value);
  }
}

function routingFieldsOf(objectMapping: ObjectMapping): FieldMapping[] {
  return objectMapping.fields.filter(
    (field) =>
      field.fixedValue === undefined && !/^ref$/i.test(field.propertyName),
  );
}

function routingSignatureOf(objectMapping: ObjectMapping): string {
  return Array.from(
    new Set(routingFieldsOf(objectMapping).map((field) => field.sourceColumn)),
  )
    .sort()
    .join("\u0000");
}

function valuePresent(value: unknown): boolean {
  return (
    value !== undefined && value !== null && String(value).trim().length > 0
  );
}

function generatedDocumentId(row: Record<string, unknown>): string {
  const stableRecordId =
    typeof row.__stable_record_id === "string"
      ? row.__stable_record_id.trim()
      : "";
  if (stableRecordId) return `auto_${stableRecordId}`;
  const digest = createHash("sha256")
    .update(
      JSON.stringify(
        Object.fromEntries(
          Object.entries(row)
            .filter(([name]) => !name.startsWith("__"))
            .sort(([left], [right]) => left.localeCompare(right)),
        ),
      ),
    )
    .digest("hex")
    .slice(0, 24);
  return `auto_${digest}`;
}

export function transformRecords(
  items: Array<Record<string, unknown>>,
  mapping: ImportMapping,
): TransformResult {
  const identityMode = mapping.identityMode ?? "business";
  const routingMode = mapping.routingMode ?? "single";
  const documents: Record<string, Array<Record<string, unknown>>> = {};
  const issues: TransformIssue[] = [];
  const byObjectType: Record<string, number> = {};
  const skippedReasons: Record<string, number> = {};
  let skipped = 0;

  const noteSkip = (reason: string) => {
    skippedReasons[reason] = (skippedReasons[reason] ?? 0) + 1;
  };

  for (const objectMapping of mapping.objects) {
    documents[objectMapping.objectTypeId] =
      documents[objectMapping.objectTypeId] ?? [];
    byObjectType[objectMapping.objectTypeId] = 0;
  }

  const multiMapping = mapping.objects.length > 1;
  const sourceOwners = new Map<string, Set<string>>();
  for (const objectMapping of mapping.objects) {
    for (const field of routingFieldsOf(objectMapping)) {
      const owners = sourceOwners.get(field.sourceColumn) ?? new Set<string>();
      owners.add(objectMapping.objectTypeId);
      sourceOwners.set(field.sourceColumn, owners);
    }
  }
  const signatureCounts = new Map<string, number>();
  for (const objectMapping of mapping.objects) {
    const signature = routingSignatureOf(objectMapping);
    signatureCounts.set(signature, (signatureCounts.get(signature) ?? 0) + 1);
  }

  type RankedObjectMapping = {
    objectMapping: ObjectMapping;
    score: number;
    exclusiveScore: number;
    hasPrimaryKey: boolean;
    meetsEvidence: boolean;
  };
  const rankObjects = (row: Record<string, unknown>): RankedObjectMapping[] =>
    mapping.objects.map((objectMapping) => {
      const routingFields = routingFieldsOf(objectMapping);
      let score = 0;
      let exclusiveScore = 0;
      for (const field of routingFields) {
        if (!valuePresent(row[field.sourceColumn])) continue;
        score += 1;
        if ((sourceOwners.get(field.sourceColumn)?.size ?? 0) === 1) {
          exclusiveScore += 1;
        }
      }
      const primaryKeyValue = objectMapping.primaryKeyColumn
        ? row[objectMapping.primaryKeyColumn]
        : undefined;
      const hasPrimaryKey = valuePresent(primaryKeyValue);
      // Two independent fields (or all fields when the object has only one)
      // are required before a mapping can claim a row in multi-object mode.
      const minimumEvidence = Math.max(
        1,
        Math.min(2, routingFields.length || 1),
      );
      const meetsEvidence =
        score >= minimumEvidence &&
        (!multiMapping ||
          routingMode !== "project" ||
          exclusiveScore >= 2 ||
          (hasPrimaryKey && exclusiveScore >= 1));
      return {
        objectMapping,
        score,
        exclusiveScore,
        hasPrimaryKey,
        meetsEvidence,
      };
    });
  const sortRanked = (
    left: RankedObjectMapping,
    right: RankedObjectMapping,
  ) =>
    Number(right.meetsEvidence) - Number(left.meetsEvidence) ||
    Number(right.hasPrimaryKey) - Number(left.hasPrimaryKey) ||
    right.score - left.score ||
    right.exclusiveScore - left.exclusiveScore;
  const selectForRow = (row: Record<string, unknown>): RankedObjectMapping[] => {
    const ranked = rankObjects(row);
    if (!multiMapping) {
      const only = ranked[0];
      return only && only.score > 0 ? [only] : [];
    }
    if (routingMode === "project") {
      // Preview can run before validateImportMapping, so also guard duplicate
      // field signatures here: an ambiguous mapping must never fan out.
      return ranked
        .filter(
          (item) =>
            item.meetsEvidence &&
            signatureCounts.get(
              routingSignatureOf(item.objectMapping),
            ) === 1,
        )
        .sort(sortRanked);
    }
    const candidates = ranked
      .filter((item) => item.meetsEvidence)
      .sort(sortRanked);
    return candidates[0] ? [candidates[0]] : [];
  };

  items.forEach((row, index) => {
    const selectedMappings = selectForRow(row);
    if (selectedMappings.length === 0) {
      skipped += 1;
      noteSkip(multiMapping ? "no_object_match" : "no_field_value");
      return;
    }

    let emitted = 0;
    for (const item of selectedMappings) {
      const objectMapping = item.objectMapping;
      const doc: Record<string, unknown> = {};
      for (const field of objectMapping.fields) {
        doc[field.propertyName] = coerceValue(
          field.fixedValue ?? row[field.sourceColumn],
          field.type,
        );
      }
      const primaryKeyValue = objectMapping.primaryKeyColumn
        ? row[objectMapping.primaryKeyColumn]
        : undefined;
      if (identityMode === "business" && objectMapping.primaryKeyColumn) {
        if (!valuePresent(primaryKeyValue)) {
          issues.push({
            row: index + 1,
            field: objectMapping.primaryKeyColumn,
            message: multiMapping
              ? `对象类 ${objectMapping.objectTypeName || objectMapping.objectTypeId} 缺少主键值，已跳过该对象写入`
              : "缺少主键值，已跳过该行",
          });
          continue;
        }
        doc.id = String(primaryKeyValue);
      } else {
        doc.id = generatedDocumentId(row);
      }
      const bucket = documents[objectMapping.objectTypeId] ?? [];
      bucket.push(doc);
      documents[objectMapping.objectTypeId] = bucket;
      emitted += 1;
    }
    if (emitted === 0) {
      skipped += 1;
      noteSkip(
        identityMode === "business"
          ? "missing_primary_key"
          : "no_object_match",
      );
    }
  });

  let deduped = 0;
  for (const objectTypeId of Object.keys(documents)) {
    const seen = new Map<string, Record<string, unknown>>();
    for (const doc of documents[objectTypeId]) {
      const key = String(doc.id);
      if (seen.has(key)) deduped += 1;
      seen.set(key, doc);
    }
    documents[objectTypeId] = Array.from(seen.values());
    byObjectType[objectTypeId] = documents[objectTypeId].length;
  }
  const documentCount = Object.values(documents).reduce(
    (sum, docs) => sum + docs.length,
    0,
  );

  return {
    documents,
    issues,
    stats: {
      rows: items.length,
      documents: documentCount,
      skipped,
      issueCount: issues.length,
      deduped,
      byObjectType,
      skippedReasons,
    },
  };
}

type PlatformObjectTypeProperty = {
  name: string;
  display_name?: string;
  type?: string;
  comment?: string;
  mapped_field?: { name?: string } | null;
};

type PlatformObjectType = {
  id: string;
  name: string;
  data_source?: { type?: string; id?: string; name?: string } | null;
  data_properties?: PlatformObjectTypeProperty[];
  [key: string]: unknown;
};

export function boundResourceIdsByObjectType(
  objectTypes: ReadonlyArray<
    Pick<PlatformObjectType, "id" | "data_source">
  >,
): Map<string, string> {
  const result = new Map<string, string>();
  for (const objectType of objectTypes) {
    const dataSource = objectType.data_source;
    if (
      dataSource?.type === "resource" &&
      typeof dataSource.id === "string" &&
      dataSource.id
    ) {
      result.set(objectType.id, dataSource.id);
    }
  }
  return result;
}

export function validateImportMapping(
  mapping: ImportMapping,
  objectTypes: PlatformObjectType[],
  items: Array<Record<string, unknown>>,
): string[] {
  const identityMode = mapping.identityMode ?? "business";
  const routingMode = mapping.routingMode ?? "single";
  const objectTypeMap = new Map(objectTypes.map((item) => [item.id, item]));
  const sourceColumns = new Set(items.flatMap((item) => Object.keys(item)));
  const errors: string[] = [];
  if (routingMode !== "single" && routingMode !== "project") {
    errors.push(`不支持的导入路由模式：${String(routingMode)}`);
  }
  if (routingMode === "project" && mapping.objects.length > 1) {
    const signatureOwners = new Map<string, string[]>();
    const sourceOwners = new Map<string, Set<string>>();
    for (const objectMapping of mapping.objects) {
      const signature = routingSignatureOf(objectMapping);
      signatureOwners.set(signature, [
        ...(signatureOwners.get(signature) ?? []),
        objectMapping.objectTypeName || objectMapping.objectTypeId,
      ]);
      for (const field of routingFieldsOf(objectMapping)) {
        const owners = sourceOwners.get(field.sourceColumn) ?? new Set<string>();
        owners.add(objectMapping.objectTypeId);
        sourceOwners.set(field.sourceColumn, owners);
      }
    }
    for (const owners of signatureOwners.values()) {
      if (owners.length > 1) {
        errors.push(
          `宽表投影模式下对象类型 ${owners.join("、")} 使用完全相同的源字段，无法确定字段归属，请手动拆分映射`,
        );
      }
    }
    for (const objectMapping of mapping.objects) {
      const hasExclusiveField = routingFieldsOf(objectMapping).some(
        (field) => (sourceOwners.get(field.sourceColumn)?.size ?? 0) === 1,
      );
      if (!hasExclusiveField) {
        errors.push(
          `宽表投影模式下对象类型 ${objectMapping.objectTypeName || objectMapping.objectTypeId} 缺少专属源字段，无法独立识别实例`,
        );
      }
    }
  }
  const seenObjectTypes = new Set<string>();
  for (const objectMapping of mapping.objects) {
    if (seenObjectTypes.has(objectMapping.objectTypeId)) {
      errors.push(
        `对象类型 ${objectMapping.objectTypeName || objectMapping.objectTypeId} 重复`,
      );
      continue;
    }
    seenObjectTypes.add(objectMapping.objectTypeId);
    const objectType = objectTypeMap.get(objectMapping.objectTypeId);
    if (!objectType) {
      errors.push(`对象类型不存在：${objectMapping.objectTypeId}`);
      continue;
    }
    if (objectMapping.fields.length === 0) {
      errors.push(
        `对象类型 ${objectType.name || objectType.id} 没有配置字段映射`,
      );
      continue;
    }
    const properties = new Set(
      (objectType.data_properties ?? [])
        .map((property) => String(property.name ?? ""))
        .filter(Boolean),
    );
    const targetProperties = new Set<string>();
    for (const field of objectMapping.fields) {
      if (field.fixedValue === undefined && !sourceColumns.has(field.sourceColumn)) {
        errors.push(`源字段不存在：${field.sourceColumn}`);
      }
      if (!properties.has(field.propertyName) && field.propertyName !== "ref") {
        errors.push(
          `对象类型 ${objectType.name || objectType.id} 不存在属性 ${field.propertyName}`,
        );
      }
      if (
        field.propertyName !== "ref" &&
        targetProperties.has(field.propertyName)
      ) {
        errors.push(`属性 ${field.propertyName} 被多个源字段重复映射`);
      }
      targetProperties.add(field.propertyName);
    }
    const primaryKeys = Array.isArray(objectType.primary_keys)
      ? objectType.primary_keys.map(String)
      : [];
    const requiredPrimaryKey = primaryKeys[0];
    if (identityMode === "business" && requiredPrimaryKey) {
      const primaryField = objectMapping.fields.find(
        (field) => field.propertyName === requiredPrimaryKey,
      );
      if (!primaryField) {
        errors.push(
          `对象类型 ${objectType.name || objectType.id} 必须映射主键属性 ${requiredPrimaryKey}`,
        );
      } else if (objectMapping.primaryKeyColumn !== primaryField.sourceColumn) {
        errors.push(`主键列必须映射到属性 ${requiredPrimaryKey}`);
      }
    } else if (
      identityMode === "business" &&
      objectMapping.primaryKeyColumn &&
      !objectMapping.fields.some(
        (field) => field.sourceColumn === objectMapping.primaryKeyColumn,
      )
    ) {
      errors.push("主键列没有对应的目标属性映射");
    }
  }
  return [...new Set(errors)];
}

async function listObjectTypes(
  token: string,
  networkId: string,
): Promise<PlatformObjectType[]> {
  const raw = await getJson<{ entries?: PlatformObjectType[] }>(
    `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(networkId)}/object-types`,
    token,
  );
  return Array.isArray(raw.entries) ? raw.entries : [];
}

async function getObjectType(
  token: string,
  networkId: string,
  objectTypeId: string,
): Promise<PlatformObjectType> {
  const raw = await getJson<{ entries?: PlatformObjectType[] }>(
    `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(
      networkId,
    )}/object-types/${encodeURIComponent(objectTypeId)}`,
    token,
  );
  const entry = Array.isArray(raw.entries) ? raw.entries[0] : undefined;
  if (!entry) throw new Error(`对象类型 ${objectTypeId} 读取失败`);
  return entry;
}

type VegaResource = {
  id?: string;
  name?: string;
  tags?: string[];
  description?: string;
  enabled?: boolean;
  status?: string;
  category?: string;
  catalog_id?: string;
  schema?: string;
  source_identifier?: string;
  source_metadata?: Record<string, unknown>;
  schema_definition?: Array<Record<string, unknown>>;
  index_config?: Record<string, unknown>;
  update_time?: number;
  auto_create_table?: boolean;
  [key: string]: unknown;
};

export type ImportTargetKind = "dataset" | "table";

export function classifyImportTarget(
  resource: Pick<VegaResource, "category"> | undefined,
): ImportTargetKind | undefined {
  if (!resource?.category) return undefined;
  if (resource.category === "table") return "table";
  if (resource.category === "dataset") return "dataset";
  return undefined;
}

async function readVegaResource(
  token: string,
  resourceId: string,
): Promise<VegaResource | undefined> {
  const res = await fetch(
    `${GATEWAY_BASE}/api/vega-backend/v1/resources/${encodeURIComponent(resourceId)}`,
    { headers: authHeaders(token) },
  );
  if (res.status === 404) return undefined;
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`读取数据资源失败（HTTP ${res.status}）：${text.slice(0, 300)}`);
  }
  const raw = (await res.json()) as unknown;
  if (raw && typeof raw === "object") {
    const record = raw as Record<string, unknown>;
    const entry = record.entry ?? record.resource ?? record.data;
    if (entry && typeof entry === "object") return entry as VegaResource;
    if (Array.isArray(record.entries) && record.entries[0]) {
      return record.entries[0] as VegaResource;
    }
    return record as VegaResource;
  }
  return undefined;
}

type ManagedStorageTarget = { catalogId: string; schema: string };

async function readManagedStorageTarget(
  token: string,
): Promise<ManagedStorageTarget | undefined> {
  const catalogId = process.env.COPILOT_MANAGED_STORAGE_CATALOG_ID?.trim();
  const schema = process.env.COPILOT_MANAGED_STORAGE_SCHEMA?.trim();
  if (catalogId && schema) return { catalogId, schema };
  try {
    const res = await fetch(
      `${GATEWAY_BASE}/api/bkn-backend/v1/managed-storage/default`,
      { headers: authHeaders(token) },
    );
    if (!res.ok) return undefined;
    const raw = (await res.json()) as Record<string, unknown>;
    const resolvedCatalog = String(raw.catalog_id ?? "").trim();
    const resolvedSchema = String(raw.schema ?? "").trim();
    if (!resolvedCatalog || !resolvedSchema) return undefined;
    return { catalogId: resolvedCatalog, schema: resolvedSchema };
  } catch {
    return undefined;
  }
}

async function readCatalogBuiltIn(
  token: string,
  catalogId: string,
): Promise<boolean> {
  const res = await fetch(
    `${GATEWAY_BASE}/api/vega-backend/v1/catalogs/${encodeURIComponent(catalogId)}`,
    {
      headers: { authorization: `Bearer ${token}` },
    },
  );
  if (!res.ok) return true;
  const data = (await res.json()) as {
    built_in?: boolean;
    entry?: { built_in?: boolean };
    entries?: Array<{ built_in?: boolean }>;
  };
  const entry = data.entry ?? data.entries?.[0];
  return Boolean(data.built_in ?? entry?.built_in ?? false);
}

async function ensureImportCatalog(token: string): Promise<string> {
  const catalogId = DATASET_CATALOG_ID;
  const res = await fetch(
    `${GATEWAY_BASE}/api/vega-backend/v1/catalogs/${encodeURIComponent(catalogId)}`,
    {
      headers: { authorization: `Bearer ${token}` },
    },
  );
  if (res.ok) return catalogId;
  if (res.status !== 404) {
    const text = await res.text();
    throw new Error(
      `读取导入目录失败（HTTP ${res.status}）：${text.slice(0, 200)}`,
    );
  }
  await sendJson(
    "POST",
    `${GATEWAY_BASE}/api/vega-backend/v1/catalogs`,
    token,
    {
      id: catalogId,
      name: catalogId,
      tags: [],
      description:
        "智能构建「导入数据」使用的资源目录（非内置，供知识网络托管代理读取）",
      enabled: true,
      connector_type: "",
      connector_config: {},
    },
    60000,
  );
  return catalogId;
}

function vegaFieldType(type?: string): string {
  switch ((type ?? "").toLowerCase()) {
    case "integer":
    case "unsigned integer":
      return "integer";
    case "float":
    case "number":
    case "double":
      return "float";
    case "boolean":
      return "boolean";
    case "datetime":
    case "timestamp":
      return "datetime";
    case "json":
      return "json";
    default:
      return "string";
  }
}

function extraSchemaFields(
  fields: FieldMapping[],
  objectType: PlatformObjectType,
) {
  // Keep every object property that is not supplied by the source mapping in
  // the Vega schema.  The managed table may create a synthetic `id` column,
  // but BKN still validates the object binding against schema_definition.
  // Omitting it here makes the physical table and the resource metadata
  // disagree and can surface as ObjectType.InvalidParameter during import.
  const mapped = new Set(fields.map((field) => field.propertyName));
  const usedColumns = new Set(mapped);
  const usedDisplayNames = new Set<string>();
  const result: Array<Record<string, unknown>> = [];
  for (const property of objectType.data_properties ?? []) {
    const column = property.name;
    if (!column || usedColumns.has(column)) continue;
    usedColumns.add(column);
    let displayName = property.display_name ?? column;
    if (usedDisplayNames.has(displayName)) displayName = column;
    if (usedDisplayNames.has(displayName))
      displayName = column + "_" + result.length;
    usedDisplayNames.add(displayName);
    result.push({
      name: column,
      display_name: displayName,
      type: vegaFieldType(property.type),
      description: property.comment ?? "",
      original_name: column,
      features: [],
      attributes: {},
    });
  }
  return result;
}

async function createDatasetResource(
  token: string,
  name: string,
  description: string,
  fields: FieldMapping[],
  objectType: PlatformObjectType,
): Promise<VegaResource> {
  const catalogId = await ensureImportCatalog(token);
  const catalogBuiltIn = await readCatalogBuiltIn(token, catalogId);
  const body = {
    catalog_id: catalogId,
    built_in: catalogBuiltIn,
    category: "dataset",
    name,
    description,
    enabled: true,
    status: "active",
    schema_definition: (() => {
      const seen = new Set<string>();
      const list: Array<Record<string, unknown>> = [];
      const push = (
        name: string,
        displayName: string,
        type: string,
        originalName: string,
      ) => {
        const key = name.trim();
        if (!key || seen.has(key)) return;
        seen.add(key);
        list.push({
          name: key,
          display_name: displayName || key,
          type,
          description: "",
          original_name: originalName,
          features: [],
          attributes: {},
        });
      };
      push("id", "ID", "string", "id");
      for (const field of fields) {
        push(
          field.propertyName,
          field.propertyName,
          field.type === "number"
            ? "float"
            : field.type === "datetime"
              ? "datetime"
              : field.type === "boolean"
                ? "boolean"
                : "string",
          field.sourceColumn,
        );
      }
      for (const extra of extraSchemaFields(fields, objectType)) {
        push(
          String((extra as Record<string, unknown>).name ?? ""),
          String((extra as Record<string, unknown>).display_name ?? ""),
          String((extra as Record<string, unknown>).type ?? "string"),
          String((extra as Record<string, unknown>).original_name ?? ""),
        );
      }
      return list;
    })(),
  };
  return sendJson<VegaResource>(
    "POST",
    `${GATEWAY_BASE}/api/vega-backend/v1/resources`,
    token,
    body,
    60000,
  );
}

function importSchemaDefinition(
  fields: FieldMapping[],
  objectType: PlatformObjectType,
  primaryKeyProperty = "id",
): Array<Record<string, unknown>> {
  const seen = new Set<string>();
  const list: Array<Record<string, unknown>> = [];
  const push = (
    name: string,
    displayName: string,
    type: string,
    originalName: string,
  ) => {
    const key = name.trim();
    if (!key || seen.has(key)) return;
    seen.add(key);
    list.push({
      name: key,
      display_name: displayName || key,
      type,
      description: "",
      original_name: originalName,
      features: [],
      attributes: {},
    });
  };
  push(primaryKeyProperty, primaryKeyProperty, "string", primaryKeyProperty);
  for (const field of fields) {
    push(
      field.propertyName,
      field.propertyName,
      field.type === "number"
        ? "float"
        : field.type === "datetime"
          ? "datetime"
          : field.type === "boolean"
            ? "boolean"
            : "string",
      field.sourceColumn,
    );
  }
  for (const extra of extraSchemaFields(fields, objectType)) {
    push(
      String((extra as Record<string, unknown>).name ?? ""),
      String((extra as Record<string, unknown>).display_name ?? ""),
      String((extra as Record<string, unknown>).type ?? "string"),
      String((extra as Record<string, unknown>).original_name ?? ""),
    );
  }
  return list;
}

function schemaFieldNames(resource: VegaResource): Set<string> {
  const schema = Array.isArray(resource.schema_definition)
    ? resource.schema_definition
    : [];
  return new Set(
    schema
      .map((field) => String(field?.name ?? "").trim())
      .filter((name) => name.length > 0),
  );
}

function resourcePrimaryKeys(resource: VegaResource): string[] {
  const configured = resource.index_config?.primary_key_fields;
  if (Array.isArray(configured)) {
    const keys = configured
      .map((key) => String(key).trim())
      .filter((key) => key.length > 0);
    if (keys.length > 0) return keys;
  }
  const source = resource.source_metadata?.primary_keys;
  if (Array.isArray(source)) {
    return source
      .map((key) => String(key).trim())
      .filter((key) => key.length > 0);
  }
  return [];
}

export function importResourceNeedsSchemaRepair(
  resource: VegaResource,
  objectType: PlatformObjectType,
  primaryKeyProperty: string,
): boolean {
  const fields = schemaFieldNames(resource);
  const properties = (objectType.data_properties ?? [])
    .map((property) => String(property?.name ?? "").trim())
    .filter((name) => name.length > 0);
  if (properties.some((name) => !fields.has(name))) return true;
  const primaryKeys = resourcePrimaryKeys(resource);
  return primaryKeys.length === 0 || !primaryKeys.includes(primaryKeyProperty);
}

async function repairImportedTableResource(
  token: string,
  networkId: string,
  resource: VegaResource,
  objectType: PlatformObjectType,
  fields: FieldMapping[],
  primaryKeyProperty: string,
): Promise<VegaResource> {
  if (!resource.id || !resource.name || !importResourceNeedsSchemaRepair(resource, objectType, primaryKeyProperty)) {
    return resource;
  }
  const importPrefix = `${networkId}_${objectType.id}_import_`.toLowerCase();
  if (!resource.name.toLowerCase().startsWith(importPrefix)) return resource;
  const updateTime = Number(resource.update_time ?? 0);
  if (!Number.isFinite(updateTime) || updateTime <= 0) {
    throw new Error("导入资源元数据缺少更新时间，无法自动修复，请重新选择数据源后导入");
  }
  const primaryKeys = [primaryKeyProperty];
  const sourceMetadata = {
    ...(resource.source_metadata ?? {}),
    primary_keys: primaryKeys,
  };
  const indexConfig = {
    ...(resource.index_config ?? {}),
    primary_key_fields: primaryKeys,
    incremental_fields: Array.isArray(resource.index_config?.incremental_fields)
      ? resource.index_config.incremental_fields
      : ["bkn_updated_at"],
  };
  await sendJson(
    "PUT",
    `${GATEWAY_BASE}/api/vega-backend/v1/resources/${encodeURIComponent(resource.id)}`,
    token,
    {
      id: resource.id,
      catalog_id: resource.catalog_id,
      name: resource.name,
      tags: resource.tags ?? [],
      description: resource.description ?? "",
      category: "table",
      enabled: resource.enabled !== false,
      status: resource.status ?? "active",
      schema: resource.schema ?? "",
      source_identifier: resource.source_identifier ?? resource.name,
      source_metadata: sourceMetadata,
      schema_definition: importSchemaDefinition(fields, objectType, primaryKeyProperty),
      index_config: indexConfig,
      expected_update_time: updateTime,
    },
    60000,
  );
  const repaired = await readVegaResource(token, resource.id);
  if (!repaired) throw new Error("导入资源修复后无法重新读取资源");
  return repaired;
}

async function createTableResource(
  token: string,
  networkId: string,
  objectType: PlatformObjectType,
  name: string,
  description: string,
  fields: FieldMapping[],
  primaryKeyProperty?: string,
): Promise<VegaResource> {
  const target = await readManagedStorageTarget(token);
  if (!target) {
    throw new Error(
      "没有可用的托管存储配置，无法自动创建物理表。请先配置托管存储目录和 schema。",
    );
  }
  const schemaDefinition = importSchemaDefinition(
    fields,
    objectType,
    primaryKeyProperty,
  );
  const primaryKeys = primaryKeyProperty ? [primaryKeyProperty] : ["id"];
  return sendJson<VegaResource>(
    "POST",
    `${GATEWAY_BASE}/api/vega-backend/v1/resources`,
    token,
    {
      catalog_id: target.catalogId,
      name,
      description,
      category: "table",
      enabled: true,
      status: "active",
      schema: target.schema,
      auto_create_table: true,
      managed_clock: "bkn_updated_at",
      object_owner: { kn_id: networkId, object_type_id: objectType.id },
      source_metadata: { primary_keys: primaryKeys },
      index_config: {
        primary_key_fields: primaryKeys,
        incremental_fields: ["bkn_updated_at"],
      },
      schema_definition: schemaDefinition,
    },
    60000,
  );
}

async function deleteDocumentsByKeys(
  token: string,
  resourceId: string,
  ids: string[],
): Promise<void> {
  const unique = Array.from(
    new Set(ids.map((id) => id.trim()).filter(Boolean)),
  );
  if (unique.length === 0) return;
  for (let index = 0; index < unique.length; index += 100) {
    const chunk = unique.slice(index, index + 100);
    const url = `${GATEWAY_BASE}/api/vega-backend/v1/resources/${encodeURIComponent(resourceId)}/data`;
    const res = await fetch(url, {
      method: "POST",
      headers: {
        ...authHeaders(token),
        "content-type": "application/json",
        "x-http-method-override": "DELETE",
      },
      body: JSON.stringify({
        filter_condition: { field: "id", operation: "in", value: chunk },
      }),
    });
    if (!res.ok && res.status !== 404 && res.status !== 204) {
      const text = await res.text();
      throw new Error(
        `按主键清理旧文档失败（HTTP ${res.status}）：${text.slice(0, 300)}`,
      );
    }
  }
}

async function deleteObjectInstance(
  token: string,
  networkId: string,
  objectTypeId: string,
  primaryKeyValues: Record<string, unknown>,
): Promise<void> {
  const res = await fetch(
    `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(networkId)}/object-types/${encodeURIComponent(objectTypeId)}/instances`,
    {
      method: "DELETE",
      headers: { ...authHeaders(token), "content-type": "application/json" },
      body: JSON.stringify({
        branch: "main",
        primary_key_values: primaryKeyValues,
      }),
    },
  );
  if (!res.ok && res.status !== 404) {
    const text = await res.text();
    throw new Error(`删除已有实例失败（HTTP ${res.status}）：${text.slice(0, 300)}`);
  }
}

function primaryKeyPropertyOf(mapping: ObjectMapping): string {
  const field = mapping.fields.find(
    (item) => item.sourceColumn === mapping.primaryKeyColumn,
  );
  return field?.propertyName || "id";
}

function primaryKeyPropertyOfObjectType(
  objectType: PlatformObjectType,
  mapping: ObjectMapping,
): string {
  const primaryKeys = Array.isArray(objectType.primary_keys)
    ? objectType.primary_keys
        .map((key) => String(key ?? "").trim())
        .filter((key) => key.length > 0)
    : [];
  if (primaryKeys.length > 0) return primaryKeys[0];
  const legacyPrimaryKey = String(objectType.primaryKey ?? "").trim();
  return legacyPrimaryKey || primaryKeyPropertyOf(mapping);
}

async function writeTableInstance(
  token: string,
  networkId: string,
  objectTypeId: string,
  mapping: ObjectMapping,
  doc: Record<string, unknown>,
  writeMode: ImportWriteMode,
  resourceCreated = false,
  primaryKeyPropertyOverride?: string,
  identityMode: "system" | "business" = "business",
): Promise<void> {
  const primaryKeyProperty =
    primaryKeyPropertyOverride || primaryKeyPropertyOf(mapping);
  const primaryKeyValue =
    identityMode === "system"
      ? doc.id
      : doc[primaryKeyProperty] ?? doc.id;
  if (primaryKeyValue === undefined || primaryKeyValue === null || primaryKeyValue === "") {
    throw new Error(`实例缺少主键属性 ${primaryKeyProperty}`);
  }
  const primaryKeyValues = { [primaryKeyProperty]: primaryKeyValue };
  const mappedProperties = Object.fromEntries(
    mapping.fields
      .filter((field) => field.propertyName)
      .map((field) => [field.propertyName, doc[field.propertyName]]),
  );
  // The platform still validates the object type's configured primary key in
  // system-identity mode. Use the generated stable id as that property value,
  // while leaving any source business-key column available as a normal field.
  if (identityMode === "system" || mappedProperties[primaryKeyProperty] === undefined) {
    mappedProperties[primaryKeyProperty] = primaryKeyValue;
  }
  const endpoint = `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(networkId)}/object-types/${encodeURIComponent(objectTypeId)}/instances`;
  if (writeMode === "replace") {
    if (!resourceCreated) {
      await deleteObjectInstance(token, networkId, objectTypeId, primaryKeyValues);
    }
  } else {
    const properties = { ...mappedProperties };
    delete properties[primaryKeyProperty];
    const update = await fetch(endpoint, {
      method: "PATCH",
      headers: { ...authHeaders(token), "content-type": "application/json" },
      body: JSON.stringify({
        branch: "main",
        primary_key_values: primaryKeyValues,
        properties,
      }),
    });
    if (update.ok) return;
    if (update.status !== 404) {
      const text = await update.text();
      throw new Error(`更新实例失败（HTTP ${update.status}）：${text.slice(0, 300)}`);
    }
  }
  const create = await fetch(endpoint, {
    method: "POST",
    headers: { ...authHeaders(token), "content-type": "application/json" },
    body: JSON.stringify({ branch: "main", properties: mappedProperties }),
  });
  if (!create.ok) {
    const text = await create.text();
    throw new Error(`写入实例失败（HTTP ${create.status}）：${text.slice(0, 300)}`);
  }
}

async function writeDocument(
  token: string,
  resourceId: string,
  doc: Record<string, unknown>,
): Promise<void> {
  const url = `${GATEWAY_BASE}/api/vega-backend/v1/resources/${encodeURIComponent(resourceId)}/data`;
  const res = await fetch(url, {
    method: "POST",
    headers: {
      ...authHeaders(token),
      "content-type": "application/json",
      "x-http-method-override": "POST",
    },
    body: JSON.stringify(doc),
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(
      `写入文档失败（HTTP ${res.status}）：${text.slice(0, 300)}`,
    );
  }
}

async function bindObjectType(
  token: string,
  networkId: string,
  objectType: PlatformObjectType,
  resource: VegaResource,
  fields: FieldMapping[],
): Promise<void> {
  const fieldTypes = new Map(
    fields.map((field) => [field.propertyName, field.type]),
  );
  const properties = Array.isArray(objectType.data_properties)
    ? objectType.data_properties
    : [];
  const nextProperties = properties.map((property) => ({
    ...property,
    mapped_field: {
      name: property.name,
      type: property.type ?? fieldTypes.get(property.name) ?? "string",
      display_name: property.display_name ?? property.name,
    },
  }));
  const payload = {
    ...objectType,
    data_properties: nextProperties,
    data_source: { type: "resource", id: resource.id, name: resource.name },
  };
  await sendJson(
    "PUT",
    `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(networkId)}/object-types/${encodeURIComponent(
      objectType.id,
    )}`,
    token,
    payload,
    60000,
  );
}

export async function suggestMapping(
  token: string,
  spaceId: string,
  dataset: DataDataset,
  networkId: string,
) {
  const profile = await profileDataset(token, spaceId, dataset);
  return suggestMappingByProfile(token, networkId, profile);
}

export function selectSuggestedMappingCandidates<
  T extends {
    score: number;
    matchesPrimaryKey: boolean;
    independentFields?: number;
  },
>(candidates: readonly T[], limit = 3): T[] {
  const ranked = [...candidates].sort((left, right) => {
    const leftScore = left.score + (left.matchesPrimaryKey ? 1 : 0);
    const rightScore = right.score + (right.matchesPrimaryKey ? 1 : 0);
    return rightScore - leftScore;
  });
  const top = ranked[0];
  if (!top) return [];
  const threshold = Math.max(3, Math.ceil(top.score * 0.75));
  const extendedThreshold = Math.max(3, Math.ceil(top.score * 0.4));
  return ranked
    .filter(
      (candidate, index) =>
        index === 0 ||
        candidate.score >= threshold ||
        ((candidate.independentFields ?? 0) >= 3 &&
          candidate.score >= extendedThreshold),
    )
    .slice(0, limit);
}

export async function suggestMappingByProfile(
  token: string,
  networkId: string,
  profile: DatasetProfile,
  options: { allowFallback?: boolean } = {},
) {
  const objectTypes = await listObjectTypes(token, networkId);
  const detailed: Array<{
    id: string;
    name: string;
    primaryKey?: string;
    properties: Array<{ name: string; displayName: string; type: string }>;
  }> = [];
  for (const objectType of objectTypes) {
    const full = await getObjectType(token, networkId, objectType.id);
    const raw = full as Record<string, unknown>;
    const properties = Array.isArray(raw.data_properties)
      ? (raw.data_properties as Array<Record<string, unknown>>)
      : [];
    const primaryKeys = Array.isArray(raw.primary_keys)
      ? (raw.primary_keys as unknown[])
      : [];
    detailed.push({
      id: objectType.id,
      name: objectType.name,
      primaryKey:
        primaryKeys.length > 0 ? String(primaryKeys[0] ?? "") : undefined,
      properties: properties.map((property) => ({
        name: String(property.name ?? ""),
        displayName: String(property.display_name ?? property.name ?? ""),
        type: String(property.type ?? "string"),
      })),
    });
  }
  const warnings: string[] = [];
  const normalized = (value: string) =>
    value
      .toLowerCase()
      .replace(/[()（）]/g, " ")
      .replace(
        /\s+(?:℃|°c|°|%|mm|cm|km\/h|hpa|knots?|m\/s|m|s|节)\s*$/i,
        "",
      )
      .replace(/[\s_\-:：]/g, "");
  const looseKey = (value: string) =>
    normalized(value).replace(
      /提取|原文|文本|吨|数量|条|代码|说明|路径|时间|日期|名称|号/g,
      "",
    );
  const columns = profile.fields;
  const semanticHint = normalized(
    `${profile.dataset.name} ${profile.dataset.targetTable}`,
  );
  const candidateAliases = (id: string, name: string): string[] =>
    [name, id]
      .map((value) =>
        normalized(value).replace(/(数据|记录|信息|清单|详情|表)$/g, ""),
      )
      .filter((value) => value.length >= 2);

  type Candidate = {
    objectType: (typeof detailed)[number];
    fields: FieldMapping[];
    score: number;
    matchesPrimaryKey: boolean;
    independentFields: number;
    semanticScore: number;
  };
  const candidates: Candidate[] = [];
  for (const candidate of detailed) {
    const fields: FieldMapping[] = [];
    const usedColumns = new Set<string>();
    for (const property of candidate.properties) {
      const exact = columns.find(
        (field) =>
          !usedColumns.has(field.name) &&
          (normalized(field.name) === normalized(property.name) ||
            normalized(field.name) === normalized(property.displayName)),
      );
      const propKey = looseKey(property.displayName);
      const fuzzy =
        exact ??
        columns.find((field) => {
          if (usedColumns.has(field.name)) return false;
          const columnKey = looseKey(field.name);
          if (!columnKey) return false;
          if (columnKey === propKey) return true;
          if (propKey.length < 3) return false;
          return propKey.includes(columnKey) || columnKey.includes(propKey);
        });
      const match = exact ?? fuzzy;
      if (!match) continue;
      usedColumns.add(match.name);
      fields.push({
        sourceColumn: match.name,
        propertyName: property.name,
        type:
          match.type === "number"
            ? "number"
            : match.type === "datetime"
              ? "datetime"
              : match.type === "boolean"
                ? "boolean"
                : "string",
      });
    }
    const matchesPrimaryKey =
      Boolean(candidate.primaryKey) &&
      fields.some((field) => field.propertyName === candidate.primaryKey);
    if (fields.length >= 2) {
      const semanticScore = Math.max(
        0,
        ...candidateAliases(candidate.id, candidate.name)
          .filter((alias) => semanticHint.includes(alias))
          .map((alias) => alias.length),
      );
      candidates.push({
        objectType: candidate,
        fields,
        score: fields.length,
        matchesPrimaryKey,
        independentFields: 0,
        semanticScore,
      });
    }
  }
  const signatureOfCandidate = (candidate: Candidate): string =>
    candidate.fields
      .map((field) => field.sourceColumn)
      .sort()
      .join("\u0000");
  const groups = new Map<string, Candidate[]>();
  for (const candidate of candidates) {
    const signature = signatureOfCandidate(candidate);
    groups.set(signature, [...(groups.get(signature) ?? []), candidate]);
  }
  const distinctCandidates: Candidate[] = [];
  for (const group of groups.values()) {
    if (group.length === 1) {
      distinctCandidates.push(group[0]);
      continue;
    }
    const rankedGroup = [...group].sort((left, right) => {
      const leftScore =
        left.semanticScore * 100 +
        left.score +
        (left.matchesPrimaryKey ? 1 : 0);
      const rightScore =
        right.semanticScore * 100 +
        right.score +
        (right.matchesPrimaryKey ? 1 : 0);
      return rightScore - leftScore;
    });
    const top = rankedGroup[0];
    const semanticWinner =
      top &&
      top.semanticScore > 0 &&
      rankedGroup.filter(
        (candidate) => candidate.semanticScore === top.semanticScore,
      ).length === 1;
    if (semanticWinner) {
      distinctCandidates.push(top);
    } else {
      warnings.push(
        `对象类型 ${group
          .map((candidate) => candidate.objectType.name)
          .join("、")} 的字段结构完全相同，无法自动判断数据归属，请手动选择目标对象类`,
      );
    }
  }
  const sourceCandidateCounts = new Map<string, number>();
  for (const candidate of distinctCandidates) {
    for (const column of new Set(
      candidate.fields.map((field) => field.sourceColumn),
    )) {
      sourceCandidateCounts.set(
        column,
        (sourceCandidateCounts.get(column) ?? 0) + 1,
      );
    }
  }
  for (const candidate of distinctCandidates) {
    candidate.independentFields = candidate.fields.filter(
      (field) => sourceCandidateCounts.get(field.sourceColumn) === 1,
    ).length;
  }
  const picked = selectSuggestedMappingCandidates(distinctCandidates, 8);

  if (picked.length === 0) {
    if (!options.allowFallback) {
      warnings.push(
        "该工作表未匹配到对象类型，请手动选择字段映射或跳过此工作表",
      );
      return {
        profile,
        objectTypes: detailed,
        mapping: { routingMode: "single" as const, objects: [] },
        warnings,
      };
    }
    const fallback = detailed[0];
    if (!fallback) {
      return {
        profile,
        objectTypes: detailed,
        mapping: { routingMode: "single" as const, objects: [] },
        warnings: ["目标知识网络没有对象类型"],
      };
    }
    const fields: FieldMapping[] = [];
    for (const field of columns.slice(
      0,
      Math.min(columns.length, fallback.properties.length),
    )) {
      const property = fallback.properties[fields.length];
      if (!property) break;
      fields.push({
        sourceColumn: field.name,
        propertyName: property.name,
        type:
          field.type === "number"
            ? "number"
            : field.type === "datetime"
              ? "datetime"
              : "string",
      });
    }
    const primaryKeyColumn =
      profile.fields.find(
        (field) =>
          /(^id$|_id$|_code$|编号|编码|代码)/i.test(field.name) &&
          field.distinctCount === profile.sampled,
      )?.name ??
      profile.fields.find(
        (field) =>
          field.distinctCount === profile.sampled &&
          field.type !== "datetime" &&
          field.type !== "number",
      )?.name;
    warnings.push("字段名与本体属性差异较大，已按顺序兜底映射，请人工确认");
    return {
      profile,
      objectTypes: detailed,
      mapping: {
        routingMode: "single" as const,
        objects: [
          {
            objectTypeId: fallback.id,
            objectTypeName: fallback.name,
            primaryKeyColumn,
            fields,
          },
        ],
      },
      warnings,
    };
  }

  const objects: ObjectMapping[] = picked.map(({ objectType, fields }) => {
    const declaredKey = objectType.primaryKey
      ? fields.find((field) => field.propertyName === objectType.primaryKey)
      : undefined;
    const businessKey = fields.find((field) =>
      /(_id$|_code$|_no$|^id$|^code$|^no$)/i.test(field.propertyName),
    );
    const headerKey = fields.find((field) =>
      /(^id$|_id$|^code$|_code$|_no$|编号|编码|代码|序号)/i.test(
        field.sourceColumn,
      ),
    );
    const uniqueColumn = columns.find(
      (field) =>
        field.distinctCount === profile.sampled &&
        field.distinctCount > 0 &&
        field.type !== "datetime" &&
        field.type !== "number",
    )?.name;
    return {
      objectTypeId: objectType.id,
      objectTypeName: objectType.name,
      primaryKeyColumn:
        declaredKey?.sourceColumn ??
        businessKey?.sourceColumn ??
        headerKey?.sourceColumn ??
        uniqueColumn,
      fields,
    };
  });
  if (picked.length > 1) {
    warnings.push(
      "数据中匹配到 " +
        String(picked.length) +
        " 个字段结构独立的对象类型，已启用宽表投影模式，请确认是否都需要导入",
    );
  }
  return {
    profile,
    objectTypes: detailed,
    mapping: {
      routingMode: (picked.length > 1
        ? "project"
        : "single") as ImportRoutingMode,
      objects,
    },
    warnings,
  };
}

type ImportSource = {
  datasetId?: string;
  sourceLabel: string;
  sourceKind?: "file" | "dataset" | "table" | "report_graph";
  sourceName?: string;
};

function watermarkText(value: unknown): string {
  if (value === null || value === undefined) return "";
  return String(value).trim();
}

function compareWatermark(left: unknown, right: string): number {
  const leftText = watermarkText(left);
  if (!leftText) return -1;
  const leftNumber = Number(leftText);
  const rightNumber = Number(right);
  if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber))
    return leftNumber - rightNumber;
  const leftTime = Date.parse(leftText);
  const rightTime = Date.parse(right);
  if (Number.isFinite(leftTime) && Number.isFinite(rightTime))
    return leftTime - rightTime;
  return leftText < right ? -1 : leftText > right ? 1 : 0;
}

function maxWatermark(values: string[]): string | undefined {
  let max: string | undefined;
  for (const value of values) {
    if (!value) continue;
    if (!max || compareWatermark(value, max) > 0) max = value;
  }
  return max;
}

function computeObjectWatermark(
  docs: Array<Record<string, unknown>>,
  objectMapping: ObjectMapping,
  field: string,
): string | undefined {
  const mapped = objectMapping.fields.find(
    (item) => item.sourceColumn === field || item.propertyName === field,
  );
  const propertyName = mapped?.propertyName ?? field;
  return maxWatermark(
    docs.map((doc) => watermarkText(doc[propertyName])).filter(Boolean),
  );
}

export function watermarkCandidates(profile: DatasetProfile): string[] {
  return profile.fields
    .filter((item) => item.type === "datetime" || item.type === "number")
    .map((item) => item.name);
}

export function findLastImport(
  networkId: string,
  sourceLabel: string,
):
  | {
      finishedAt: string;
      writeMode?: ImportWriteMode;
      watermark?: ImportWatermark;
    }
  | undefined {
  const matched = readHistoryFile().find(
    (item) => item.networkId === networkId && item.sourceLabel === sourceLabel,
  );
  if (!matched) return undefined;
  return {
    finishedAt: matched.finishedAt,
    writeMode: matched.writeMode,
    watermark: matched.watermark,
  };
}

async function runImport(
  token: string,
  networkId: string,
  mapping: ImportMapping,
  items: Array<Record<string, unknown>>,
  source: ImportSource,
  options: ImportOptions = {},
): Promise<ImportReport> {
  const startedAt = new Date();
  const identityMode = mapping.identityMode ?? "business";
  const requestedUpsert = options.writeMode === "upsert";
  const watermarkField = options.watermark?.field;
  const lastImport = watermarkField
    ? findLastImport(networkId, source.sourceLabel)
    : undefined;
  const watermarkValue =
    options.watermark?.value || lastImport?.watermark?.value || "";
  const writeMode: ImportWriteMode = requestedUpsert ? "upsert" : "replace";
  const watermark = watermarkField
    ? { field: watermarkField, value: watermarkValue }
    : undefined;
  const edited = applyImportRowEdits(items, options);
  const filtered =
    writeMode === "upsert" && watermark?.value
      ? edited.filter(
          (item) =>
            compareWatermark(item[watermark.field], watermark.value as string) >
            0,
        )
      : edited;
  const report: ImportReport = {
    ok: false,
    networkId,
    datasetId: source.datasetId ?? "",
    startedAt: startedAt.toISOString(),
    finishedAt: startedAt.toISOString(),
    elapsedMs: 0,
    objects: [],
    issues: [],
    writeMode,
    watermark: writeMode === "upsert" ? watermark : undefined,
    sourceLabel: source.sourceLabel,
    sourceKind: source.sourceKind,
    sourceName: source.sourceName,
    routingMode: mapping.routingMode ?? "single",
    mappingSummary: mapping.objects.map((objectMapping) => ({
      objectTypeId: objectMapping.objectTypeId,
      objectTypeName: objectMapping.objectTypeName,
      primaryKeyProperty: objectMapping.fields.find(
        (field) => field.sourceColumn === objectMapping.primaryKeyColumn,
      )?.propertyName,
      fields: objectMapping.fields.map((field) => ({
        sourceColumn: field.sourceColumn,
        propertyName: field.propertyName,
        type: field.type,
      })),
    })),
  };
  try {
    const objectTypes = await Promise.all(
      Array.from(new Set(mapping.objects.map((item) => item.objectTypeId))).map(
        (objectTypeId) => getObjectType(token, networkId, objectTypeId),
      ),
    );
    const mappingErrors = validateImportMapping(mapping, objectTypes, items);
    if (mappingErrors.length > 0) {
      throw new Error(`字段映射无效：${mappingErrors.slice(0, 5).join("；")}`);
    }
    const transformed = transformRecords(filtered, mapping);
    report.issues = transformed.issues.slice(0, 200);
    report.routing = {
      total: filtered.length,
      assigned: transformed.stats.documents,
      skipped: transformed.stats.skipped,
      byObjectType: transformed.stats.byObjectType ?? {},
      skippedReasons: transformed.stats.skippedReasons,
      deduped: transformed.stats.deduped ?? 0,
    };
    if (requestedUpsert && !watermarkValue) {
      report.issues.push({
        row: 0,
        message: "未提供水位：本次按主键 upsert（删除同主键旧文档后写入）",
      });
    }
    // The object type's current data_source is authoritative. Import history is
    // append-only and can contain stale or deleted resource ids; using it here
    // made replace/upsert operate on an old resource while the real one stayed
    // bound and accumulated or lost data unpredictably.
    const boundResources = boundResourceIdsByObjectType(objectTypes);
    for (const objectMapping of mapping.objects) {
      const entry: ImportReport["objects"][number] = {
        objectTypeId: objectMapping.objectTypeId,
        objectTypeName: objectMapping.objectTypeName,
        written: 0,
        failed: 0,
        bound: false,
      };
      report.objects.push(entry);
      const docs = transformed.documents[objectMapping.objectTypeId] ?? [];
      if (docs.length === 0) {
        entry.error =
          mapping.objects.length > 1
            ? "未匹配到可写入该对象类的数据行"
            : "没有可导入的数据行";
        continue;
      }
      try {
        const previousId = boundResources.get(objectMapping.objectTypeId);
        const previousResource = previousId
          ? await readVegaResource(token, previousId)
          : undefined;
        const previousKind = classifyImportTarget(previousResource);
        const fullObjectType = await getObjectType(
          token,
          networkId,
          objectMapping.objectTypeId,
        );
        let resource: VegaResource;
        let resourceKind: ImportTargetKind;
        let resourceCreated = false;
        if (previousResource?.id && previousKind === "table") {
          // A bound physical table is authoritative. Import only its rows and
          // never delete or replace the resource metadata.
          resource = await repairImportedTableResource(
            token,
            networkId,
            previousResource,
            fullObjectType,
            objectMapping.fields,
            primaryKeyPropertyOfObjectType(fullObjectType, objectMapping),
          );
          resourceKind = "table";
        } else {
          const resourceName =
            `${networkId}_${objectMapping.objectTypeId}_import_${Date.now()}`.toLowerCase();
          resource = await createTableResource(
            token,
            networkId,
            fullObjectType,
            resourceName,
            `由「导入数据」从${source.sourceLabel}生成`,
            objectMapping.fields,
            primaryKeyPropertyOfObjectType(fullObjectType, objectMapping),
          );
          resourceKind = "table";
          resourceCreated = true;
        }
        entry.resourceId = resource.id;
        entry.resourceName = resource.name ?? String(resource.id ?? "");
        entry.storageKind = resourceKind;
        entry.resourceCreated = resourceCreated;
        if (!resource.id) throw new Error("创建数据资源失败：未返回资源 ID");
        const target = objectTypes.find(
          (item) => item.id === objectMapping.objectTypeId,
        );
        if (resourceCreated && target) {
          await bindObjectType(
            token,
            networkId,
            fullObjectType,
            resource,
            objectMapping.fields,
          );
          entry.bound = true;
        }
        if (resourceKind === "dataset" && writeMode === "upsert") {
          const ids = docs
            .map((doc) => String(doc.id ?? ""))
            .filter((id) => id.length > 0);
          await deleteDocumentsByKeys(token, resource.id, ids);
        }
        const concurrency = 4;
        for (let index = 0; index < docs.length; index += concurrency) {
          const chunk = docs.slice(index, index + concurrency);
          const results = await Promise.allSettled(
            chunk.map((doc) =>
              resourceKind === "table"
                ? writeTableInstance(
                    token,
                    networkId,
                    objectMapping.objectTypeId,
                    objectMapping,
                    doc,
                    writeMode,
                    resourceCreated,
                    primaryKeyPropertyOfObjectType(fullObjectType, objectMapping),
                    identityMode,
                  )
                : writeDocument(token, resource.id as string, doc),
            ),
          );
          results.forEach((result) => {
            if (result.status === "fulfilled") {
              entry.written += 1;
            }
            else {
              entry.failed += 1;
              if (!entry.error) {
                const reason = result.reason as unknown;
                entry.error =
                  reason instanceof Error ? reason.message : String(reason);
              }
            }
          });
        }
        if (writeMode === "upsert" && watermark) {
          entry.watermark = computeObjectWatermark(
            docs,
            objectMapping,
            watermark.field,
          );
        }
        if (target && !entry.bound) {
          const full = await getObjectType(token, networkId, target.id);
          await bindObjectType(
            token,
            networkId,
            full,
            resource,
            objectMapping.fields,
          );
          entry.bound = true;
        }
      } catch (error) {
        entry.error = error instanceof Error ? error.message : String(error);
      }
    }
    const finishedAt = new Date();
    report.ok = report.objects.every((item) => !item.error);
    report.finishedAt = finishedAt.toISOString();
    report.elapsedMs = finishedAt.getTime() - startedAt.getTime();
    if (writeMode === "upsert" && watermark) {
      const values = report.objects
        .map((item) => item.watermark)
        .filter((item): item is string => Boolean(item));
      report.watermark = {
        field: watermark.field,
        value: maxWatermark(values) || watermark.value,
      };
    }
    if (report.ok) {
      const importedObjectTypeIds = new Set(
        report.objects
          .filter((item) => item.bound)
          .map((item) => item.objectTypeId),
      );
      if (importedObjectTypeIds.size > 0) {
        report.relations = await collectReportRelations(
          token,
          networkId,
          importedObjectTypeIds,
        ).catch(() => []);
      }
    }
    appendHistory(report);
    return report;
  } catch (error) {
    const finishedAt = new Date();
    report.finishedAt = finishedAt.toISOString();
    report.elapsedMs = finishedAt.getTime() - startedAt.getTime();
    report.error = error instanceof Error ? error.message : String(error);
    appendHistory(report);
    return report;
  }
}

export async function importDataset(
  token: string,
  spaceId: string,
  dataset: DataDataset,
  networkId: string,
  mapping: ImportMapping,
  options: ImportOptions = {},
): Promise<ImportReport> {
  const collected = await collectDatasetRecords(token, spaceId, dataset.id, {
    sheetName: options.sheetName,
    tableId: options.tableId,
  });
  const sheetSuffix = options.sheetName
    ? `·工作表「${options.sheetName}」`
    : "";
  return runImport(
    token,
    networkId,
    mapping,
    collected,
    {
      datasetId:
        dataset.id +
        (options.tableId
          ? "::table::" + options.tableId
          : options.sheetName
            ? "::" + options.sheetName
            : ""),
      sourceLabel: `数据集「${dataset.name}」${sheetSuffix}`,
      sourceKind: "dataset",
      sourceName: options.sheetName || dataset.name,
    },
    options,
  );
}

export async function importReportGraph(
  token: string,
  spaceId: string,
  graph: ReportGraphSource,
  recordType: ReportGraphRecordType,
  networkId: string,
  mapping: ImportMapping,
  options: ImportOptions = {},
): Promise<ImportReport> {
  const items = await collectReportGraphRecords(
    token,
    spaceId,
    graph.id,
    recordType,
  );
  const recordLabel = REPORT_GRAPH_RECORD_LABELS[recordType];
  return runImport(
    token,
    networkId,
    mapping,
    items,
    {
      datasetId: `report_graph:${graph.id}:${recordType}`,
      sourceLabel: `报文图谱「${graph.name}」·${recordLabel}`,
      sourceKind: "report_graph",
      sourceName: `${graph.name} · ${recordLabel}`,
    },
    options,
  );
}

export type MergeSheetSpec = {
  datasetId: string;
  tableId?: string;
  sheetName?: string;
  label?: string;
};

export type SheetLink = {
  leftDatasetId: string;
  leftLabel: string;
  rightDatasetId: string;
  rightLabel: string;
  leftColumn: string;
  rightColumn: string;
  column: string;
  matchRate: number;
};

export type MergeSheetsResult = {
  joinKey: string;
  sourceCount: number;
  recordCount: number;
  links: SheetLink[];
  report: ImportReport;
};

type SheetLinkCandidate = {
  leftColumn: string;
  rightColumn: string;
  matchRate: number;
  sameName: boolean;
  uniqueness: number;
};

function normalizedLinkValue(value: unknown): string {
  if (typeof value !== "string" && typeof value !== "number") return "";
  let normalized = String(value)
    .normalize("NFKC")
    .trim()
    .toLowerCase()
    .replace(/[\s_\-—–·.,，。/\\()（）[\]{}]+/g, "");
  while (normalized.startsWith("海军")) normalized = normalized.slice(2);
  if (normalized.endsWith("军港")) normalized = normalized.slice(0, -2);
  if (normalized.endsWith("基地")) normalized = normalized.slice(0, -2);
  if (normalized.endsWith("港口")) normalized = normalized.slice(0, -2);
  return normalized;
}

function isBatchJoinColumn(column: string): boolean {
  const raw = column.trim();
  const lower = raw.toLowerCase();
  return (
    /(^|_)(batch|batch_id|batch_no|ingest_batch|etl_batch|load_batch)(_|$)/i.test(lower) ||
    /^(批次|批次号|批次编号|入库批次|导入批次)$/.test(raw)
  );
}

function isNonBusinessMergeColumn(column: string): boolean {
  if (isBatchJoinColumn(column)) return true;
  const raw = column.trim();
  const lower = raw.toLowerCase();
  // 入库时间、系统来源、状态等列在不同表里经常取相同值，不能作为业务连接列。
  if (
    /(^|_)(created_at|updated_at|recorded_at|inserted_at|ingested_at|collected_at|modified_at|changed_at|timestamp|ts|date|time)(_|$)/i.test(
      lower,
    )
  ) {
    return true;
  }
  if (/(^|_)(source_system|source|status|state|level)$/i.test(lower)) return true;
  return /^(创建时间|更新时间|记录时间|入库时间|时间|日期|来源系统|状态|等级)$/.test(raw);
}

function linkColumnFamily(column: string): string {
  const raw = column.trim();
  const lower = raw.toLowerCase();
  // 入库批次字段通常在所有表里取同一个值，只能说明“同批导入”，不能代表业务关系。
  if (isBatchJoinColumn(column)) {
    return "";
  }
  if (
    /(^id$)|(_id$)|(_no$)|(_code$)|(_key$)|(?:ID|Id)$/.test(raw) ||
    /编号|编码|代码|序号|号码|号$/.test(raw)
  ) {
    return "identity";
  }
  if (
    /(^id$)|(_id$)|(_no$)|(_code$)|(_key$)/.test(lower)
  ) {
    return "identity";
  }
  if (/当前单位|单位|组织|隶属|上级|舰队|指挥部/.test(column)) {
    return "organization";
  }
  if (/驻泊|军港|基地|港口|所在地/.test(column)) return "location";
  if (/姓名|军官|人员/.test(column)) return "person";
  return "";
}

function linkColumnPriority(column: string): number {
  const family = linkColumnFamily(column);
  if (family === "identity") return 4;
  if (family === "organization") return 3;
  if (family === "location") return 2;
  if (family === "person") return 1;
  return 0;
}

function columnValues(
  rows: Array<Record<string, unknown>>,
  column: string,
): string[] {
  return Array.from(
    new Set(
      rows
        .map((row) => normalizedLinkValue(row[column]))
        .filter((value) => value.length > 0),
    ),
  );
}

function columnMatchRate(leftValues: string[], rightValues: string[]): number {
  if (leftValues.length === 0 || rightValues.length === 0) return 0;
  const rightSet = new Set(rightValues);
  let matched = 0;
  for (const left of leftValues) {
    if (
      rightSet.has(left) ||
      (left.length >= 2 &&
        rightValues.some(
          (right) =>
            right.length >= 2 &&
            Math.max(left.length, right.length) <=
              Math.min(left.length, right.length) * 2 + 2 &&
            (right.includes(left) || left.includes(right)),
        ))
    ) {
      matched += 1;
    }
  }
  return Math.min(1, matched / Math.min(leftValues.length, rightValues.length));
}

function columnUniqueRatio(
  rows: Array<Record<string, unknown>>,
  column: string,
): number {
  if (rows.length === 0) return 0;
  return columnValues(rows, column).length / rows.length;
}

function bestSheetLinkCandidate(
  leftRows: Array<Record<string, unknown>>,
  rightRows: Array<Record<string, unknown>>,
): SheetLinkCandidate | null {
  const leftColumns = new Set<string>();
  leftRows.forEach((row) =>
    Object.keys(row).forEach((key) => {
      if (!key.startsWith("__")) leftColumns.add(key);
    }),
  );
  const rightColumns = new Set<string>();
  rightRows.forEach((row) =>
    Object.keys(row).forEach((key) => {
      if (!key.startsWith("__")) rightColumns.add(key);
    }),
  );

  let best: SheetLinkCandidate | null = null;
  for (const leftColumn of leftColumns) {
    const leftFamily = linkColumnFamily(leftColumn);
    const leftValues = columnValues(leftRows, leftColumn);
    for (const rightColumn of rightColumns) {
      const sameName = leftColumn === rightColumn;
      const rightFamily = linkColumnFamily(rightColumn);
      if (!leftFamily || leftFamily !== rightFamily) continue;
      const matchRate = columnMatchRate(leftValues, columnValues(rightRows, rightColumn));
      const threshold = sameName ? 0.4 : 0.6;
      if (matchRate < threshold) continue;
      const uniqueness = Math.max(
        columnUniqueRatio(leftRows, leftColumn),
        columnUniqueRatio(rightRows, rightColumn),
      );
      const candidate = {
        leftColumn,
        rightColumn,
        matchRate,
        sameName,
        uniqueness,
      };
      if (
        !best ||
        (candidate.sameName && !best.sameName) ||
        (candidate.sameName === best.sameName && candidate.matchRate > best.matchRate) ||
        (candidate.sameName === best.sameName &&
          candidate.matchRate === best.matchRate &&
          candidate.uniqueness > best.uniqueness) ||
        (candidate.sameName === best.sameName &&
          candidate.matchRate === best.matchRate &&
          candidate.uniqueness === best.uniqueness &&
          linkColumnPriority(candidate.leftColumn) > linkColumnPriority(best.leftColumn)) ||
        (candidate.sameName === best.sameName &&
          candidate.matchRate === best.matchRate &&
          candidate.uniqueness === best.uniqueness &&
          linkColumnPriority(candidate.leftColumn) === linkColumnPriority(best.leftColumn) &&
          candidate.leftColumn.localeCompare(best.leftColumn, "zh-CN") < 0)
      ) {
        best = candidate;
      }
    }
  }
  return best;
}

/** 探测多个数据集之间可连接的列（同名列优先，兼容不同列名的语义匹配）。 */
export function detectSheetLinks(
  items: Array<{ datasetId: string; label: string; rows: Array<Record<string, unknown>> }>,
): SheetLink[] {
  const links: SheetLink[] = [];
  for (let leftIndex = 0; leftIndex < items.length; leftIndex += 1) {
    for (let rightIndex = leftIndex + 1; rightIndex < items.length; rightIndex += 1) {
      const left = items[leftIndex];
      const right = items[rightIndex];
      const best = bestSheetLinkCandidate(left.rows, right.rows);
      if (best) {
        links.push({
          leftDatasetId: left.datasetId,
          leftLabel: left.label,
          rightDatasetId: right.datasetId,
          rightLabel: right.label,
          leftColumn: best.leftColumn,
          rightColumn: best.rightColumn,
          column: best.sameName
            ? best.leftColumn
            : `${best.leftColumn} → ${best.rightColumn}`,
          matchRate: Number(best.matchRate.toFixed(3)),
        });
      }
    }
  }
  return links;
}

function stripInternal(record: Record<string, unknown>) {
  const output: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(record)) {
    if (!key.startsWith("__")) output[key] = value;
  }
  return output;
}

const MIN_MERGE_JOIN_COVERAGE = 0.8;

/**
 * 选择合并导入的连接列：
 * - 排除入库批次列（同名同值只能说明同批导入，不能代表业务关联）；
 * - 要求每一张被合并的表与基准表双向唯一值覆盖率都足够高，避免 id / 名称偶然重合导致错合并。
 */
export function pickJoinKey(tables: Array<Array<Record<string, unknown>>>): string {
  const [base, ...others] = tables;
  if (!base || others.length === 0) return "";
  const uniqueValues = (rows: Array<Record<string, unknown>>, key: string) =>
    new Set(
      rows
        .map((row) => String(row[key] ?? ""))
        .filter((value) => value !== ""),
    );
  const common = Object.keys(base[0] ?? {}).filter(
    (key) =>
      !isNonBusinessMergeColumn(key) &&
      others.every((table) => table.some((row) => key in row)),
  );
  let best = "";
  let bestScore = 0;
  for (const key of common) {
    const baseValues = uniqueValues(base, key);
    if (baseValues.size === 0) continue;
    let usable = true;
    let score = 0;
    for (const table of others) {
      const otherValues = uniqueValues(table, key);
      if (otherValues.size === 0) {
        usable = false;
        break;
      }
      let baseHits = 0;
      for (const value of baseValues) {
        if (otherValues.has(value)) baseHits += 1;
      }
      let otherHits = 0;
      for (const value of otherValues) {
        if (baseValues.has(value)) otherHits += 1;
      }
      const coverage = Math.min(
        baseHits / baseValues.size,
        otherHits / otherValues.size,
      );
      if (coverage < MIN_MERGE_JOIN_COVERAGE) {
        usable = false;
        break;
      }
      score += coverage;
    }
    if (usable && score > bestScore) {
      bestScore = score;
      best = key;
    }
  }
  return best;
}

export async function importMergedSheets(
  token: string,
  spaceId: string,
  networkId: string,
  sheets: MergeSheetSpec[],
  mapping: ImportMapping | undefined,
  options: ImportOptions = {},
): Promise<MergeSheetsResult> {
  if (sheets.length < 2) {
    throw new Error("至少需要两个数据集或工作表才能合并导入");
  }
  const tables = await Promise.all(
    sheets.map((sheet) =>
      collectDatasetRecords(token, spaceId, sheet.datasetId, {
        sheetName: sheet.sheetName,
        tableId: sheet.tableId,
      }).then((records) => records.map(stripInternal)),
    ),
  );
  const joinKey = pickJoinKey(tables);
  if (!joinKey) {
    throw new Error("这些数据集之间没有可用于合并的公共列");
  }
  const [base, ...others] = tables;
  const indexes = others.map((table) => {
    const map = new Map<string, Record<string, unknown>>();
    for (const row of table) {
      const value = String(row[joinKey] ?? "");
      if (value !== "" && !map.has(value)) map.set(value, row);
    }
    return map;
  });
  const merged: Array<Record<string, unknown>> = base.map((row) => {
    const output: Record<string, unknown> = { ...row };
    const key = String(row[joinKey] ?? "");
    others.forEach((_table, index) => {
      const other = indexes[index].get(key);
      if (!other) return;
      for (const [column, value] of Object.entries(other)) {
        if (column === joinKey) continue;
        const target = column in output ? `${sheets[index + 1].label ?? column}:${column}` : column;
        output[target] = value;
      }
    });
    return output;
  });
  let effectiveMapping = mapping;
  if (!effectiveMapping || effectiveMapping.objects.length === 0) {
    const profile: DatasetProfile = {
      dataset: {
        id: sheets.map((sheet) => sheet.datasetId).join("+"),
        name: sheets.map((sheet) => sheet.label ?? sheet.sheetName ?? sheet.datasetId).join(" + "),
        dataType: "table",
        description: "",
        recordCount: merged.length,
        targetTable: "",
      },
      total: merged.length,
      sampled: merged.length,
      fields: profileRecords(merged),
    };
    const suggestion = await suggestMappingByProfile(token, networkId, profile);
    effectiveMapping = suggestion.mapping as ImportMapping;
  }
  const report = await runImport(
    token,
    networkId,
    effectiveMapping,
    merged,
    {
      datasetId: sheets
        .map((sheet) => `${sheet.datasetId}${sheet.sheetName ? "::" + sheet.sheetName : ""}`)
        .join("+"),
      sourceLabel: `合并导入 ${sheets.length} 个数据集（连接列 ${joinKey}）`,
      sourceKind: "dataset",
      sourceName: sheets.map((sheet) => sheet.label ?? sheet.sheetName ?? sheet.datasetId).join(" + "),
    },
    options,
  );
  const links = detectSheetLinks(
    sheets.map((sheet, index) => ({
      datasetId: sheet.datasetId,
      label: sheet.label ?? sheet.sheetName ?? sheet.datasetId,
      rows: tables[index] ?? [],
    })),
  );
  return { joinKey, sourceCount: sheets.length, recordCount: merged.length, links, report };
}

export async function importFileRecords(
  token: string,
  fileName: string,
  buffer: Buffer,
  networkId: string,
  mapping: ImportMapping,
  options: ImportOptions = {},
): Promise<ImportReport> {
  const tables = await extractRecords(fileName, buffer, MAX_RECORDS);
  const first = tables
    .filter((table) => table.records.length > 0)
    .sort(
      (left, right) =>
        right.headers.length - left.headers.length ||
        right.records.length - left.records.length,
    )[0];
  if (!first) {
    const now = new Date();
    const report: ImportReport = {
      ok: false,
      networkId,
      datasetId: "",
      startedAt: now.toISOString(),
      finishedAt: now.toISOString(),
      elapsedMs: 0,
      objects: [],
      issues: [],
      error: "文件里没有解析到数据行（仅支持 Excel / CSV，且需要有表头）",
    };
    appendHistory(report);
    return report;
  }
  return runImport(
    token,
    networkId,
    mapping,
    first.records,
    {
      sourceLabel: `文件「${fileName}」`,
      sourceKind: "file",
      sourceName: fileName,
    },
    options,
  );
}

type PlatformRelationType = {
  id?: string;
  name?: string;
  source_object_type_id?: string;
  target_object_type_id?: string;
  type?: string;
  comment?: string;
  tags?: string[];
  mapping_rules?: Array<{
    source_property?: { name?: string };
    target_property?: { name?: string };
  }>;
};

export type RelationMappingInfo = {
  id: string;
  name: string;
  type?: string;
  sourceObjectTypeId: string;
  targetObjectTypeId: string;
  sourceProperty: string;
  targetProperty: string;
  validFromProperty: string;
  validToProperty: string;
};

function toRelationMappingInfo(
  item: PlatformRelationType,
): RelationMappingInfo {
  const rule = item.mapping_rules?.[0];
  return {
    id: String(item.id ?? ""),
    name: String(item.name ?? item.id ?? ""),
    type: item.type,
    sourceObjectTypeId: String(item.source_object_type_id ?? ""),
    targetObjectTypeId: String(item.target_object_type_id ?? ""),
    sourceProperty: String(rule?.source_property?.name ?? ""),
    targetProperty: String(rule?.target_property?.name ?? ""),
    validFromProperty: "",
    validToProperty: "",
  };
}

export async function listRelationMappings(
  token: string,
  networkId: string,
): Promise<RelationMappingInfo[]> {
  const [relationTypes, validityMappings] = await Promise.all([
    listRelationTypes(token, networkId),
    listStoredRelationValidity(networkId),
  ]);
  return mergeRelationValidityMappings(
    relationTypes
      .filter((item) => item.id)
      .map((item) => toRelationMappingInfo(item)),
    validityMappings,
  );
}

export async function updateRelationMapping(
  token: string,
  networkId: string,
  relationTypeId: string,
  sourceProperty: string,
  targetProperty: string,
  validity: RelationValidityInput = {},
): Promise<RelationMappingInfo> {
  const detailUrl = `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(
    networkId,
  )}/relation-types/${encodeURIComponent(relationTypeId)}`;
  const detail = await getJson<
    { entries?: PlatformRelationType[] } | PlatformRelationType[]
  >(detailUrl, token);
  const entry = Array.isArray(detail) ? detail[0] : detail.entries?.[0];
  if (!entry) throw new Error("关系类型不存在：" + relationTypeId);
  const payload: Record<string, unknown> = {
    id: entry.id,
    name: entry.name,
    type: entry.type ?? "direct",
    source_object_type_id: entry.source_object_type_id,
    target_object_type_id: entry.target_object_type_id,
    comment: entry.comment,
    tags: entry.tags ?? [],
    mapping_rules: [
      {
        source_property: { name: sourceProperty },
        target_property: { name: targetProperty },
      },
    ],
  };
  const res = await fetch(detailUrl, {
    method: "PUT",
    headers: { ...authHeaders(token), "content-type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(
      `更新关系映射失败（HTTP ${res.status}）：${text.slice(0, 200)}`,
    );
  }
  const normalized = normalizeRelationValidity(validity);
  await saveStoredRelationValidity(networkId, relationTypeId, normalized);
  return {
    ...toRelationMappingInfo({
      ...entry,
      mapping_rules: [
        {
          source_property: { name: sourceProperty },
          target_property: { name: targetProperty },
        },
      ],
    }),
    ...normalized,
  };
}

type CreatedRelationProperty = {
  objectTypeId: string;
  objectTypeName?: string;
  propertyName: string;
  side: "source" | "target";
};

async function readRelationTypeDetail(
  token: string,
  networkId: string,
  relationTypeId: string,
): Promise<PlatformRelationType> {
  const url = `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(
    networkId,
  )}/relation-types/${encodeURIComponent(relationTypeId)}`;
  const detail = await getJson<
    { entries?: PlatformRelationType[] } | PlatformRelationType[]
  >(url, token);
  const entry = Array.isArray(detail) ? detail[0] : detail.entries?.[0];
  if (!entry) throw new Error("关系类型不存在：" + relationTypeId);
  return entry;
}

async function ensureObjectTypeProperty(
  token: string,
  networkId: string,
  objectTypeId: string | undefined,
  propertyName: string,
): Promise<{ objectTypeName?: string } | null> {
  if (!objectTypeId || !propertyName) return null;
  const objectType = await getObjectType(token, networkId, objectTypeId);
  const properties = Array.isArray(objectType.data_properties)
    ? [...objectType.data_properties]
    : [];
  if (properties.some((property) => property.name === propertyName))
    return null;
  const nextProperties = [
    ...properties,
    { name: propertyName, display_name: propertyName, type: "string" },
  ];
  await sendJson(
    "PUT",
    `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(
      networkId,
    )}/object-types/${encodeURIComponent(objectTypeId)}`,
    token,
    { ...objectType, data_properties: nextProperties },
    60000,
  );
  return { objectTypeName: objectType.name };
}

export async function ensureRelationMapping(
  token: string,
  networkId: string,
  relationTypeId: string,
  sourceProperty: string,
  targetProperty: string,
  options: {
    autoCreate?: boolean;
    validFromProperty?: string;
    validToProperty?: string;
  } = {},
): Promise<{
  mapping: RelationMappingInfo;
  createdProperties: CreatedRelationProperty[];
}> {
  const entry = await readRelationTypeDetail(token, networkId, relationTypeId);
  const createdProperties: CreatedRelationProperty[] = [];
  if (options.autoCreate !== false) {
    const required: Array<{
      side: "source" | "target";
      objectTypeId?: string;
      propertyName: string;
    }> = [
      {
        side: "source",
        objectTypeId: entry.source_object_type_id,
        propertyName: sourceProperty,
      },
      {
        side: "target",
        objectTypeId: entry.target_object_type_id,
        propertyName: targetProperty,
      },
    ];
    for (const item of required) {
      const created = await ensureObjectTypeProperty(
        token,
        networkId,
        item.objectTypeId,
        item.propertyName,
      );
      if (created) {
        createdProperties.push({
          objectTypeId: item.objectTypeId ?? "",
          objectTypeName: created.objectTypeName,
          propertyName: item.propertyName,
          side: item.side,
        });
      }
    }
  }
  const mapping = await updateRelationMapping(
    token,
    networkId,
    relationTypeId,
    sourceProperty,
    targetProperty,
    {
      validFromProperty: options.validFromProperty,
      validToProperty: options.validToProperty,
    },
  );
  return { mapping, createdProperties };
}

async function listRelationTypes(
  token: string,
  networkId: string,
): Promise<PlatformRelationType[]> {
  const url = `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(
    networkId,
  )}/relation-types?limit=200&offset=0`;
  const data = await getJson<
    { entries?: PlatformRelationType[] } | PlatformRelationType[]
  >(url, token);
  if (Array.isArray(data)) return data;
  return data.entries ?? [];
}

type SubgraphPath = {
  relations?: Array<{
    relation_type_id?: string;
    source_object_id?: string;
    target_object_id?: string;
  }>;
};

async function queryRelationEdges(
  token: string,
  networkId: string,
  relation: PlatformRelationType,
  limit = 100,
): Promise<{ edgeCount: number; samples: RelationEdgeSample[] }> {
  const url = `${GATEWAY_BASE}/api/ontology-query/v1/knowledge-networks/${encodeURIComponent(
    networkId,
  )}/subgraph`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 60000);
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: {
        ...authHeaders(token),
        "content-type": "application/json",
        "x-http-method-override": "GET",
      },
      body: JSON.stringify({
        source_object_type_id: relation.source_object_type_id,
        direction: "forward",
        path_length: 1,
        limit,
      }),
      signal: controller.signal,
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${text.slice(0, 200)}`);
    const data = JSON.parse(text) as { relation_paths?: SubgraphPath[] };
    const samples: RelationEdgeSample[] = [];
    let edgeCount = 0;
    for (const path of data.relation_paths ?? []) {
      const edge = (path.relations ?? []).find(
        (item) => item.relation_type_id === relation.id,
      );
      if (!edge) continue;
      edgeCount += 1;
      if (samples.length < 3) {
        samples.push({
          sourceId: String(edge.source_object_id ?? ""),
          targetId: String(edge.target_object_id ?? ""),
        });
      }
    }
    return { edgeCount, samples };
  } finally {
    clearTimeout(timer);
  }
}

async function queryRelationEdgesWithRetry(
  token: string,
  networkId: string,
  relation: PlatformRelationType,
): Promise<{ edgeCount: number; samples: RelationEdgeSample[] }> {
  let lastError: unknown = null;
  for (let attempt = 0; attempt < 5; attempt += 1) {
    try {
      return await queryRelationEdges(token, networkId, relation);
    } catch (error) {
      lastError = error;
      const message = (error as Error).message ?? "";
      if (!/SyncPending|503|权限正在同步/.test(message)) break;
      await new Promise((resolve) => setTimeout(resolve, 2500));
    }
  }
  throw lastError instanceof Error ? lastError : new Error(String(lastError));
}

async function listBoundObjectTypeIds(
  token: string,
  networkId: string,
): Promise<Set<string>> {
  const bound = new Set<string>();
  try {
    const data = await getJson<{ entries?: Array<Record<string, unknown>> }>(
      `${GATEWAY_BASE}/api/bkn-backend/v1/knowledge-networks/${encodeURIComponent(networkId)}/object-types?limit=200&offset=0`,
      token,
    );
    for (const item of Array.isArray(data.entries) ? data.entries : []) {
      const dataSource = item.data_source as
        Record<string, unknown> | null | undefined;
      if (dataSource && String(dataSource.id ?? "").trim()) {
        bound.add(String(item.id ?? ""));
      }
    }
  } catch {
    // 读取失败时退回仅统计本次导入的对象类型
  }
  return bound;
}

async function collectReportRelations(
  token: string,
  networkId: string,
  importedObjectTypeIds: Set<string>,
): Promise<ReportRelation[]> {
  const relationTypes = await listRelationTypes(token, networkId);
  const boundObjectTypeIds = await listBoundObjectTypeIds(token, networkId);
  for (const objectTypeId of boundObjectTypeIds)
    importedObjectTypeIds.add(objectTypeId);
  const relevant = relationTypes.filter(
    (item) =>
      item.id &&
      item.source_object_type_id &&
      item.target_object_type_id &&
      importedObjectTypeIds.has(item.source_object_type_id) &&
      importedObjectTypeIds.has(item.target_object_type_id),
  );
  const results: ReportRelation[] = [];
  for (const relation of relevant) {
    const base: ReportRelation = {
      relationTypeId: String(relation.id),
      relationTypeName: String(relation.name ?? relation.id),
      sourceObjectTypeId: String(relation.source_object_type_id),
      targetObjectTypeId: String(relation.target_object_type_id),
      edgeCount: 0,
      samples: [],
    };
    try {
      const { edgeCount, samples } = await queryRelationEdgesWithRetry(
        token,
        networkId,
        relation,
      );
      base.edgeCount = edgeCount;
      base.samples = samples;
      if (edgeCount === 0) {
        base.note = "两端数据的主键/连接字段未匹配，暂无可关联实例";
      }
    } catch (error) {
      base.note = "暂无法统计关系边（连接字段未匹配或代理同步中）";
    }
    results.push(base);
  }
  return results;
}

function readHistoryFile(): ImportReport[] {
  try {
    if (!existsSync(HISTORY_PATH)) return [];
    const raw = JSON.parse(readFileSync(HISTORY_PATH, "utf8")) as unknown;
    return Array.isArray(raw) ? (raw as ImportReport[]) : [];
  } catch {
    return [];
  }
}

function appendHistory(report: ImportReport): void {
  try {
    mkdirSync(dirname(HISTORY_PATH), { recursive: true });
    const items = readHistoryFile();
    items.unshift(report);
    writeFileSync(
      HISTORY_PATH,
      JSON.stringify(items.slice(0, 200), null, 2),
      "utf8",
    );
  } catch {
    // 历史文件写失败不影响导入结果
  }
}

export function listImportHistory(): ImportReport[] {
  return readHistoryFile().slice(0, 200);
}

// ---------------------------------------------------------------------------
// 数据库直连数据源：平台「数据连接」（vega catalog）→ 表资源 → 原始 SQL 抽样/导入
// ---------------------------------------------------------------------------

export type DataConnection = {
  id: string;
  name: string;
  connectorType: string;
  database?: string;
};

export type ConnectionTable = {
  id: string;
  name: string;
  category: string;
  sourceIdentifier: string;
  fields: string[];
};

const VEGA_BASE = `${GATEWAY_BASE}/api/vega-backend/v1`;

export async function listDataConnections(
  token: string,
): Promise<DataConnection[]> {
  const data = await getJson<{ entries?: Array<Record<string, unknown>> }>(
    `${VEGA_BASE}/catalogs?limit=100&offset=0`,
    token,
  );
  const entries = Array.isArray(data.entries) ? data.entries : [];
  return entries
    .filter(
      (item) =>
        typeof item.connector_type === "string" &&
        item.connector_type.trim() !== "",
    )
    .map((item) => {
      const config = (item.connector_config ?? {}) as Record<string, unknown>;
      return {
        id: String(item.id ?? ""),
        name: String(item.name ?? item.id ?? ""),
        connectorType: String(item.connector_type ?? ""),
        database:
          typeof config.database === "string" ? config.database : undefined,
      };
    })
    .filter((item) => item.id);
}

export async function listConnectionTables(
  token: string,
  catalogId: string,
): Promise<ConnectionTable[]> {
  const data = await getJson<{ entries?: Array<Record<string, unknown>> }>(
    `${VEGA_BASE}/resources?catalog_id=${encodeURIComponent(catalogId)}&limit=200&offset=0`,
    token,
  );
  const entries = Array.isArray(data.entries) ? data.entries : [];
  return entries
    .filter((item) => {
      const category = String(item.category ?? "");
      return (
        category === "table" ||
        category === "logical_view" ||
        category === "view"
      );
    })
    .map((item) => ({
      id: String(item.id ?? ""),
      name: String(item.name ?? item.id ?? ""),
      category: String(item.category ?? "table"),
      sourceIdentifier: String(item.source_identifier ?? ""),
      fields: Array.isArray(item.schema_definition)
        ? (item.schema_definition as Array<Record<string, unknown>>)
            .map((field) => String(field.name ?? ""))
            .filter(Boolean)
        : [],
    }))
    .filter((item) => item.id);
}

type RawQueryResult = {
  columns: Array<{ name?: string; type?: string }>;
  entries: Array<Record<string, unknown>>;
  totalCount?: number;
};

async function runRawQuery(
  token: string,
  sql: string,
  limit: number,
  offset = 0,
): Promise<RawQueryResult> {
  const payload = await sendJson<{
    columns?: Array<{ name?: string; type?: string }>;
    entries?: Array<Record<string, unknown>>;
    total_count?: number;
  }>("POST", `${VEGA_BASE}/resources/query`, token, {
    query: sql,
    query_format: "sql",
    paging: { mode: "single", offset, limit },
    need_total: true,
  });
  return {
    columns: Array.isArray(payload.columns) ? payload.columns : [],
    entries: Array.isArray(payload.entries) ? payload.entries : [],
    totalCount:
      typeof payload.total_count === "number" ? payload.total_count : undefined,
  };
}

function tablePlaceholder(resourceId: string): string {
  return `{{${resourceId}}}`;
}

export async function countTableRows(
  token: string,
  resourceId: string,
): Promise<number | undefined> {
  const result = await runRawQuery(
    token,
    `SELECT COUNT(*) AS cnt FROM ${tablePlaceholder(resourceId)}`,
    1,
  );
  const first = result.entries[0];
  if (!first) return undefined;
  const value = first.cnt ?? first.CNT ?? Object.values(first)[0];
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export async function fetchTableRows(
  token: string,
  resourceId: string,
  maxRows = MAX_RECORDS,
  pageSize = 1000,
): Promise<Array<Record<string, unknown>>> {
  const rows: Array<Record<string, unknown>> = [];
  let offset = 0;
  while (rows.length < maxRows) {
    const limit = Math.min(pageSize, maxRows - rows.length);
    const page = await runRawQuery(
      token,
      `SELECT * FROM ${tablePlaceholder(resourceId)} LIMIT ${limit} OFFSET ${offset}`,
      limit,
      offset,
    );
    rows.push(...page.entries);
    if (page.entries.length < limit) break;
    offset += page.entries.length;
  }
  return rows;
}

export async function previewTable(
  token: string,
  networkId: string,
  catalogId: string,
  resourceId: string,
  tableName: string,
  mapping?: ImportMapping,
): Promise<{
  tableName: string;
  rows: number;
  sampleRows: Array<Record<string, unknown>>;
  profile: DatasetProfile;
  mapping: ImportMapping;
  objectTypes: unknown;
  warnings: string[];
  stats: TransformResult["stats"];
  documents: Record<string, Array<Record<string, unknown>>>;
  issues: TransformIssue[];
}> {
  const total = (await countTableRows(token, resourceId)) ?? 0;
  const sampled = await runRawQuery(
    token,
    `SELECT * FROM ${tablePlaceholder(resourceId)} LIMIT 200`,
    200,
  );
  const rows = sampled.entries;
  const profile: DatasetProfile = {
    dataset: {
      id: resourceId,
      name: tableName,
      dataType: "tabular",
      description: `数据库表 ${tableName}`,
      recordCount: total,
      targetTable: tableName,
    },
    total,
    sampled: rows.length,
    fields: profileRecords(rows),
  };
  const suggestion = await suggestMappingByProfile(token, networkId, profile);
  const resolvedMapping =
    mapping && mapping.objects.length > 0 ? mapping : suggestion.mapping;
  const transformed = transformRecords(rows.slice(0, 50), resolvedMapping);
  return {
    tableName,
    rows: total,
    sampleRows: rows.slice(0, 20),
    profile,
    mapping: resolvedMapping,
    objectTypes: suggestion.objectTypes,
    warnings:
      resolvedMapping === suggestion.mapping ? suggestion.warnings : [],
    stats: transformed.stats,
    documents: transformed.documents,
    issues: transformed.issues,
  };
}

export async function importTableRecords(
  token: string,
  networkId: string,
  catalogId: string,
  resourceId: string,
  tableName: string,
  mapping: ImportMapping,
  options: ImportOptions = {},
): Promise<ImportReport> {
  const rows = await fetchTableRows(token, resourceId);
  return runImport(
    token,
    networkId,
    mapping,
    rows,
    {
      datasetId: `${catalogId}:${tableName}`,
      sourceLabel: `数据库表 ${tableName}`,
      sourceKind: "table",
      sourceName: tableName,
    },
    options,
  );
}

// ---------------------------------------------------------------------------
// 数据溯源：对象类型 -> 数据资源 -> 来源（文件 / 数据集 / 库表） -> 批次与字段映射
// ---------------------------------------------------------------------------

export type ProvenanceField = {
  propertyName: string;
  sourceColumn?: string;
  type?: string;
  mapped?: boolean;
};

export type ProvenanceObject = {
  objectTypeId: string;
  objectTypeName: string;
  resourceId?: string;
  resourceName?: string;
  bound: boolean;
  sourceLabel?: string;
  sourceKind?: "file" | "dataset" | "table" | "report_graph";
  sourceName?: string;
  importedAt?: string;
  writeMode?: ImportWriteMode;
  written?: number;
  fields: ProvenanceField[];
};

export type ProvenanceBatch = {
  sourceLabel: string;
  sourceKind?: "file" | "dataset" | "table" | "report_graph";
  sourceName?: string;
  writeMode?: ImportWriteMode;
  finishedAt?: string;
  elapsedMs?: number;
  written: number;
  failed: number;
  objects: Array<{ objectTypeName: string; written: number; failed: number }>;
  relations: Array<{ relationTypeName: string; edgeCount: number }>;
};

export type ProvenanceRelation = {
  relationTypeId: string;
  relationTypeName: string;
  sourceObjectTypeId?: string;
  targetObjectTypeId?: string;
  sourceProperty?: string;
  targetProperty?: string;
  edgeCount?: number;
};

export type NetworkProvenance = {
  networkId: string;
  generatedAt: string;
  objects: ProvenanceObject[];
  batches: ProvenanceBatch[];
  relations: ProvenanceRelation[];
};

async function resolveResourceName(
  token: string,
  resourceId: string,
): Promise<string> {
  try {
    const payload = await getJson<{ entry?: { name?: string }; name?: string }>(
      token,
      `${GATEWAY_BASE}/api/vega-backend/v1/resources/${encodeURIComponent(resourceId)}`,
    );
    const entry = payload.entry ?? payload;
    return String(entry?.name ?? "").trim();
  } catch {
    return "";
  }
}

export async function buildNetworkProvenance(
  token: string,
  networkId: string,
): Promise<NetworkProvenance> {
  const objectTypes = await listObjectTypes(token, networkId);
  const history = listImportHistory().filter(
    (item) => item.networkId === networkId,
  );
  const latestByObjectType = new Map<string, ImportReport>();
  for (const item of history) {
    for (const obj of item.objects ?? []) {
      const key = `${item.networkId}:${obj.objectTypeId}`;
      if (!latestByObjectType.has(key)) latestByObjectType.set(key, item);
    }
  }
  const objects: ProvenanceObject[] = await Promise.all(
    objectTypes.map(async (objectType) => {
      const latest = latestByObjectType.get(`${networkId}:${objectType.id}`);
      const summary = latest?.mappingSummary?.find(
        (item) => item.objectTypeId === objectType.id,
      );
      const objectReport = latest?.objects?.find(
        (item) => item.objectTypeId === objectType.id,
      );
      const dataSource = objectType.data_source;
      const resourceId =
        dataSource?.type === "resource" && dataSource.id
          ? dataSource.id
          : undefined;
      const resourceName =
        dataSource?.type === "resource" && dataSource.name
          ? dataSource.name
          : resourceId
            ? (await resolveResourceName(token, resourceId)) || resourceId
            : "";
      const fields: ProvenanceField[] =
        summary?.fields.map((field) => ({
          propertyName: field.propertyName,
          sourceColumn: field.sourceColumn,
          type: field.type,
          mapped: true,
        })) ??
        (objectType.data_properties ?? []).map((property) => ({
          propertyName: property.name,
          sourceColumn: property.mapped_field?.name,
          type: property.type,
          mapped: Boolean(property.mapped_field?.name),
        }));
      return {
        objectTypeId: objectType.id,
        objectTypeName: objectType.name ?? objectType.id,
        resourceId,
        resourceName,
        bound: Boolean(resourceId),
        sourceLabel: latest?.sourceLabel,
        sourceKind: latest?.sourceKind,
        sourceName: latest?.sourceName,
        importedAt: latest?.finishedAt,
        writeMode: latest?.writeMode,
        written: objectReport?.written,
        fields,
      };
    }),
  );
  const batches: ProvenanceBatch[] = history.slice(0, 20).map((item) => ({
    sourceLabel: item.sourceLabel ?? "",
    sourceKind: item.sourceKind,
    sourceName: item.sourceName,
    writeMode: item.writeMode,
    finishedAt: item.finishedAt,
    elapsedMs: item.elapsedMs,
    written: (item.objects ?? []).reduce(
      (sum, obj) => sum + (obj.written ?? 0),
      0,
    ),
    failed: (item.objects ?? []).reduce(
      (sum, obj) => sum + (obj.failed ?? 0),
      0,
    ),
    objects: (item.objects ?? []).map((obj) => ({
      objectTypeName: obj.objectTypeName,
      written: obj.written ?? 0,
      failed: obj.failed ?? 0,
    })),
    relations: (item.relations ?? []).map((relation) => ({
      relationTypeName: relation.relationTypeName,
      edgeCount: relation.edgeCount,
    })),
  }));
  const relationMappings = await listRelationMappings(token, networkId).catch(
    () => [] as RelationMappingInfo[],
  );
  const latestEdges = new Map<string, number>();
  for (const item of history) {
    for (const relation of item.relations ?? []) {
      if (!latestEdges.has(relation.relationTypeId)) {
        latestEdges.set(relation.relationTypeId, relation.edgeCount);
      }
    }
  }
  const relations: ProvenanceRelation[] = relationMappings.map((item) => ({
    relationTypeId: item.id,
    relationTypeName: item.name,
    sourceObjectTypeId: item.sourceObjectTypeId,
    targetObjectTypeId: item.targetObjectTypeId,
    sourceProperty: item.sourceProperty,
    targetProperty: item.targetProperty,
    edgeCount: latestEdges.get(item.id),
  }));
  return {
    networkId,
    generatedAt: new Date().toISOString(),
    objects,
    batches,
    relations,
  };
}
