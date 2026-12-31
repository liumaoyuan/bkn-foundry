import type { FastifyInstance } from "fastify";
import { zipSync } from "fflate";

import { composeAnalyzeSource } from "../analyze-source.js";
import {
  extractTextChunked,
  extractTextChunkedPlatform,
  shouldChunkText,
  type ChunkTrace,
} from "../chunked-extract.js";
import { maskSchemaSamples, maskSensitiveText } from "../mask.js";
import { inferIrBindings } from "../bind-datasource.js";
import { buildBindingKit } from "../datasource-kit.js";
import { buildAttachPlan, type AttachTarget } from "../vega-plan.js";
import { buildIndexPlan } from "../index-plan.js";
import {
  createAlignmentViews,
  introspectSchema,
  listIntrospectTables,
  normalizeIntrospectTarget,
  testIntrospectConnection,
} from "../introspect.js";
import { attachEvidence, type EvidenceSource } from "../evidence.js";
import { dedupeRelations, dedupeWarning } from "../relations.js";
import { checkAndRepairIr, summarizeIssues } from "../ir-check.js";
import { findSynonymGroups, mergeSynonymGroups, type SynonymMerge } from "../synonyms.js";
import { mergeIrMaterial } from "../merge-material.js";
import { stripGeneratedActionTypes } from "../generation-policy.js";
import { simplifyGeneratedRelationNames } from "../relation-name.js";
import { auditIr } from "../audit.js";
import { extractIrStagedWithPlatform } from "../llm-staged.js";
import {
  applyNetworkEdit,
  buildNetworkSchemaBrief,
  planNetworkEdit,
  rollbackNetworkEdit,
  type NetworkEditOp,
} from "../network-edit.js";
import {
  extractDocument,
  extractRecords,
  extractTables,
  type ExtractedTable,
  type ExtractHealth,
} from "../extract.js";
import { applyIrOps } from "../edit.js";
import { heuristicExtract } from "../heuristic.js";
import { compileIrToBkn } from "../ir-to-bkn.js";
import { compileIrToKnPayload } from "../ir-to-kn.js";
import {
  buildSchemaBrief,
  deriveActionsAndRisks,
  mergeSchemas,
  parseSqlSchema,
  schemaStats,
  schemaToIr,
  schemaToTables,
  type Schema,
} from "../schema.js";
import { buildSchemaBaseline, mergeLlmEnrichment } from "../schema-baseline.js";
import { candidatesFromSchema, resolveTextCandidates } from "../candidate-source.js";
import { mergeSynonymObjects } from "../synonym-merge.js";
import {
  chatWithDraftPlatformStream,
  chatWithDraftStream,
  extractIrFromSchema,
  extractIrWithLlm,
  extractIrWithPlatform,
  isCompatMode,
  isLlmConfigured,
  proposeCandidateNames,
  proposeCandidateNamesPlatform,
  readModelSettings,
  testLlmConnection,
  testPlatformConnection,
} from "../llm.js";
import { listPlatformModels, type PlatformModel } from "../platform-model.js";
import {
  collectDatasetRecords,
  fetchReportGraphRecordPage,
  fetchDatasetRecords,
  importDataset,
  importFileRecords,
  importReportGraph,
  importTableRecords,
  listConnectionTables,
  listDataConnections,
  previewTable,
  listDataDatasets,
  listDatasetTables,
  listDataSpaces,
  listReportGraphs,
  listImportHistory,
  listDatasetSheets,
  profileDataset,
  profileRecords,
  suggestMappingByProfile,
  transformRecords,
  importMergedSheets,
  detectSheetLinks,
  buildNetworkProvenance,
  findLastImport,
  listRelationMappings,
  updateRelationMapping,
  ensureRelationMapping,
  resolveDatasetTableId,
  watermarkCandidates,
  REPORT_GRAPH_RECORD_LABELS,
  type ImportMapping,
  type ImportOptions,
  type ReportGraphRecordType,
} from "../data-import.js";
import {
  addInstanceRelations,
  deleteInstanceRelation,
  instanceRelationsEnabled,
  listInstanceRelations,
  restoreInstanceRelation,
  updateInstanceRelation,
} from "../instance-relations.js";
import {
  clearStoredSettings,
  isHttpUrl,
  maskApiKey,
  readEnvSettings,
  readStoredSettings,
  resolveSettings,
  writeStoredSettings,
  type ModelSettings,
} from "../settings.js";
import {
  buildRunTrace,
  listRunTraces,
  readRunTrace,
  saveRunTrace,
  sha256Text,
  toManifest,
  type RunTraceInput,
  type RunTraceModel,
} from "../run-trace.js";
import type { OntologyIr } from "../types/ir.js";
import { normalizeIr } from "../types/ir.js";

type ChatBody = {
  sessionId?: string;
  messages: { role: string; content: string }[];
  draft?: unknown;
};

type AnalyzeJsonBody = {
  text?: string;
  networkName?: string;
};

type SettingsBody = {
  mode?: string;
  platformModel?: string;
  platformModelName?: string;
  baseUrl?: string;
  model?: string;
  apiKey?: string;
};

const textEncoder = new TextEncoder();
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function toFilesObject(
  files: { path: string; content: string }[],
): Record<string, Uint8Array> {
  return Object.fromEntries(
    files.map((file) => [file.path, textEncoder.encode(file.content)]),
  );
}

function bindingWarnings(stats: {
  objects: number;
  boundObjects: number;
}): string[] {
  if (stats.objects > 0 && stats.boundObjects === 0) {
    return ["没有匹配到数据表，导入平台后需要手动绑定数据来源"];
  }
  return [];
}

/** 读取界面传入的网络名称（可选）。 */
function readNetworkName(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

/** 数据接入包的 SQL 方言：只有明确的 postgres 才用双引号，其余按 MySQL 反引号处理。 */
function readDialect(value: unknown): "mysql" | "postgres" {
  return typeof value === "string" && value.trim().toLowerCase() === "postgres"
    ? "postgres"
    : "mysql";
}

/** 由 Schema 生成草案的统一链路：结构 brief → 模型/规则 → 归一化 → 去重 → 绑定 → 证据。 */
async function analyzeSchemaSource(
  schema: Schema,
  options: {
    fallbackName: string;
    extraTables?: ExtractedTable[];
    extraEvidence?: EvidenceSource[];
  } = {
    fallbackName: "数据库知识网络",
  },
): Promise<{
  mode: "llm" | "heuristic";
  llmError?: string;
  ir: ReturnType<typeof attachEvidence>["ir"];
  warnings: string[];
  schemaStats: ReturnType<typeof schemaStats>;
  openQuestions: string[];
  binding: ReturnType<typeof inferIrBindings>["stats"];
  bindingDetails: ReturnType<typeof inferIrBindings>["details"];
  evidence: ReturnType<typeof attachEvidence>["stats"];
  summary: { objectTypes: number; relations: number; conceptGroups: number };
  masking: { columns: number; values: number };
  schemaBaseline: {
    quality: ReturnType<typeof buildSchemaBaseline>["quality"];
    summary: ReturnType<typeof buildSchemaBaseline>["summary"];
    decisions: ReturnType<typeof buildSchemaBaseline>["decisions"];
    questions: string[];
    outOfScopeDropped: number;
  };
}> {
  const masked = maskSchemaSamples(schema);
  const brief = buildSchemaBrief(masked.schema);
  const baseline = buildSchemaBaseline(masked.schema, options.fallbackName);
  const openQuestions: string[] = [];
  let mode: "llm" | "heuristic" = "heuristic";
  let llmError: string | undefined;
  let raw: unknown = null;

  if (isLlmConfigured()) {
    const result = await extractIrFromSchema(brief);
    if ("raw" in result) {
      raw = result.raw;
      mode = "llm";
    } else {
      llmError = result.error;
    }
  }

  let baselineDropped = 0;
  if (raw !== null) {
    const merged = mergeLlmEnrichment(baseline.ir, raw);
    raw = merged.ir;
    baselineDropped = merged.dropped;
  }
  if (raw === null) {
    raw = baseline.ir;
    openQuestions.push(...baseline.questions);
  } else if (raw && typeof raw === "object") {
    const fromLlm = (raw as { questions?: unknown }).questions;
    if (Array.isArray(fromLlm)) {
      for (const item of fromLlm.slice(0, 5)) {
        const text = String(item ?? "").trim();
        if (text) openQuestions.push(text);
      }
    }
  }

  const normalized = normalizeIr(raw);
  if (!normalized.ok) {
    throw new Error(
      `模型返回的本体草案不合法：${normalized.errors.join("；")}`,
    );
  }

  // 数据库结构模式：没有业务描述时，从 status/level 这类结构语义补出风险。
  const derived = deriveActionsAndRisks(schema, normalized.ir.objectTypes);
  const preparedIr = {
    ...normalized.ir,
    // 行动类由规则/动作模块维护，智能构建不再自动创建。
    actionTypes: [],
    riskTypes:
      normalized.ir.riskTypes && normalized.ir.riskTypes.length > 0
        ? normalized.ir.riskTypes
        : derived.riskTypes,
  };
  const binding = inferIrBindings(preparedIr, [
    ...(options.extraTables ?? []),
    ...schemaToTables(schema),
  ]);
  const namedIr = simplifyGeneratedRelationNames(binding.ir);
  const deduped = dedupeRelations(namedIr.relations);
  const constrainedIr = { ...namedIr, relations: deduped.relations };
  const grounded = attachEvidence(constrainedIr, [
    { fileName: "数据库结构", text: brief },
    ...(options.extraEvidence ?? []),
  ]);

  return {
    mode,
    llmError,
    ir: grounded.ir,
    warnings: [
      ...normalized.warnings,
      ...(dedupeWarning(deduped) ? [dedupeWarning(deduped) as string] : []),
      ...bindingWarnings(binding.stats),
      ...binding.warnings,
      ...(grounded.stats.objects > 0 && grounded.stats.objectsWithEvidence === 0
        ? ["没有在输入材料中找到对象名称的原文出处，证据引用为空"]
        : []),
    ],
    schemaStats: schemaStats(schema),
    schemaBaseline: {
      quality: baseline.quality,
      summary: baseline.summary,
      decisions: baseline.decisions,
      questions: baseline.questions,
      outOfScopeDropped: baselineDropped,
    },
    openQuestions,
    binding: binding.stats,
    bindingDetails: binding.details,
    evidence: grounded.stats,
    summary: {
      objectTypes: grounded.ir.objectTypes.length,
      relations: grounded.ir.relations.length,
      conceptGroups: (grounded.ir.conceptGroups ?? []).length,
    },
    masking: masked.stats,
  };
}
function splitForStreaming(text: string): string[] {
  const chunks: string[] = [];
  let index = 0;
  while (index < text.length) {
    chunks.push(text.slice(index, index + 12));
    index += 12;
  }
  return chunks.length > 0 ? chunks : [""];
}

function settingsSummary() {
  const { source, settings } = resolveSettings();
  return {
    ok: true,
    source,
    mode: settings?.mode ?? "none",
    platformModel: settings?.platformModel ?? "",
    platformModelName: settings?.platformModelName ?? "",
    baseUrl: settings?.baseUrl ?? "",
    model: settings?.model ?? "",
    apiKeyMasked: settings?.apiKey ? maskApiKey(settings.apiKey) : "",
  };
}

/** 从请求头取当前登录用户的访问令牌（平台模型模式需要透传）。 */
function readToken(request: { headers: Record<string, unknown> }): string {
  const raw = request.headers.authorization;
  const value = Array.isArray(raw) ? raw[0] : raw;
  if (typeof value !== "string" || !value.trim()) {
    return "";
  }
  return value.replace(/^Bearer\s+/i, "").trim();
}

/** 平台模式是否已就绪（有模型 + 有 token）。 */
function platformReady(token: string): boolean {
  const settings = readModelSettings();
  return Boolean(
    token && settings && settings.mode === "platform" && settings.platformModel,
  );
}

/** Run trace inputs: what the model actually saw (masked, hashed), never raw text. */
function traceInputs(params: {
  evidenceSources: EvidenceSource[];
  pastedText: string;
  schemaBrief: string;
  schemaMode: boolean;
  networkName: string;
  fileNames: string[];
}): RunTraceInput[] {
  const inputs: RunTraceInput[] = params.evidenceSources.map((source) => ({
    kind: "document",
    name: source.location ? `${source.fileName}#${source.location}` : source.fileName,
    chars: source.text.length,
    sha256: sha256Text(source.text),
  }));
  if (params.schemaMode) {
    inputs.push({
      kind: "schema",
      name: params.networkName || params.fileNames[0] || "数据库",
      chars: params.schemaBrief.length,
      sha256: sha256Text(params.schemaBrief),
    });
  }
  const pasted = params.pastedText.trim();
  if (pasted) {
    inputs.push({
      kind: "text",
      name: "粘贴文本",
      chars: pasted.length,
      sha256: sha256Text(pasted),
    });
  }
  return inputs;
}

function traceModel(settings: ModelSettings | null): RunTraceModel {
  if (settings?.mode === "platform") {
    return {
      provider: "platform",
      name: (settings.platformModelName ?? settings.platformModel ?? "platform").trim(),
    };
  }
  return { provider: "openai-compatible", name: settings?.model?.trim() || "heuristic" };
}

/**
 * Best-effort run trace persistence: a broken trace directory must never fail
 * an analysis the user already paid for.
 */
function recordRun(params: {
  mode: "llm" | "heuristic";
  settings: ModelSettings | null;
  startedAt: Date;
  inputs: RunTraceInput[];
  chunkTrace?: ChunkTrace | null;
  quality?: Record<string, number>;
  issues: Array<{ code?: string; level?: string; fixed?: boolean }>;
  summary: { objects: number; relations: number };
}): string | undefined {
  try {
    const trace = buildRunTrace({
      mode: params.mode,
      model: traceModel(params.settings),
      startedAt: params.startedAt,
      inputs: params.inputs,
      chunking: params.chunkTrace ?? undefined,
      quality: params.quality,
      issues: params.issues,
      summary: params.summary,
    });
    return saveRunTrace(trace).runId;
  } catch {
    return undefined;
  }
}

export async function copilotRoutes(app: FastifyInstance) {
  app.get("/health", async () => {
    const { source, settings } = resolveSettings();
    return {
      ok: true,
      mode: isLlmConfigured() ? "llm" : "heuristic",
      settingsSource: source,
      modelMode: settings?.mode ?? "none",
      platformModel: settings?.platformModel ?? "",
      compatMode: isCompatMode(),
    };
  });

  // ---- 平台「模型配置」里已配置的模型清单（透传当前登录用户 token） ----
  // ---- 抽取 run trace（M3b）：质量页签的数据源与 manifest 下载 ----
  app.get("/runs", async (request) => {
    const query = (request.query ?? {}) as { limit?: string | number };
    const parsed = Number(query.limit);
    const limit = Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : undefined;
    return { ok: true, runs: listRunTraces({ limit }) };
  });

  app.get("/runs/:runId", async (request, reply) => {
    const { runId } = request.params as { runId: string };
    const trace = readRunTrace(runId);
    if (!trace) {
      reply.code(404);
      return { ok: false, error: "没有找到这次抽取记录" };
    }
    return { ok: true, trace };
  });

  app.get("/runs/:runId/manifest", async (request, reply) => {
    const { runId } = request.params as { runId: string };
    const trace = readRunTrace(runId);
    if (!trace) {
      reply.code(404);
      return { ok: false, error: "没有找到这次抽取记录" };
    }
    reply.header("content-disposition", `attachment; filename="${runId}-manifest.json"`);
    reply.header("content-type", "application/json; charset=utf-8");
    return toManifest(trace);
  });

  app.get("/platform-models", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token) {
      reply.code(401);
      return { ok: false, error: "需要登录平台后才能读取平台模型列表" };
    }
    try {
      const models: PlatformModel[] = await listPlatformModels(token);
      return { ok: true, models };
    } catch (error) {
      reply.code(502);
      return {
        ok: false,
        error: error instanceof Error ? error.message : "读取平台模型失败",
      };
    }
  });

  // ---- 模型连接配置（只在本机服务端读写，key 不下发浏览器） ----
  class ImportOptionsError extends Error {}
  const dataImportError = (error: unknown): string =>
    error instanceof Error ? error.message : String(error);
  const readSpaceId = (request: unknown): string => {
    const query = (request as { query?: Record<string, unknown> }).query ?? {};
    return typeof query.spaceId === "string" && query.spaceId.length > 0
      ? query.spaceId
      : "default";
  };
  const readReportGraphRecordType = (
    value: unknown,
  ): ReportGraphRecordType | null => {
    const normalized = String(value ?? "").trim().toLowerCase();
    return normalized === "entity" ||
      normalized === "assertion" ||
      normalized === "event"
      ? normalized
      : null;
  };

  app.get("/data/spaces", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据空间" });
    try {
      return { ok: true, spaces: await listDataSpaces(token) };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/datasets", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据集" });
    try {
      return {
        ok: true,
        datasets: await listDataDatasets(token, readSpaceId(request)),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/datasets/:datasetId/profile", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据集" });
    const params = request.params as { datasetId?: string };
    const spaceId = readSpaceId(request);
    try {
      const datasets = await listDataDatasets(token, spaceId);
      const dataset = datasets.find((item) => item.id === params.datasetId);
      if (!dataset)
        return reply.code(404).send({ ok: false, error: "数据集不存在" });
      const tables =
        dataset.tables?.length
          ? dataset.tables
          : await listDatasetTables(token, spaceId, dataset.id).catch(() => []);
      const requestedTableId = resolveDatasetTableId(
        dataset.id,
        (request.query as { tableId?: string }).tableId,
      );
      const table = requestedTableId
        ? tables.find((item) => item.id === requestedTableId)
        : tables.length === 1
          ? tables[0]
          : undefined;
      if (requestedTableId && !table)
        return reply.code(404).send({ ok: false, error: "目标表不存在" });
      if (!table && tables.length > 1)
        return reply.code(409).send({
          ok: false,
          error: "当前数据集包含多张表，请选择 tableId",
          tables,
        });
      return {
        ok: true,
        table: table ?? null,
        tables,
        profile: await profileDataset(token, spaceId, dataset, 200, table?.id),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/datasets/:datasetId/sheets", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据集" });
    const params = request.params as { datasetId?: string };
    const spaceId = readSpaceId(request);
    try {
      const datasets = await listDataDatasets(token, spaceId);
      const dataset = datasets.find((item) => item.id === params.datasetId);
      if (!dataset)
        return reply.code(404).send({ ok: false, error: "数据集不存在" });
      const tables =
        dataset.tables?.length
          ? dataset.tables
          : await listDatasetTables(token, spaceId, dataset.id).catch(() => []);
      const sheets =
        tables.length > 0
          ? tables.map((table, index) => ({
              name: table.displayName,
              index,
              rowCount: table.recordCount,
              columns: table.fieldSchema
                .map((field) => String(field.name ?? ""))
                .filter(Boolean),
            }))
          : await listDatasetSheets(token, spaceId, dataset.id);
      return { ok: true, sheets };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/datasets/:datasetId/tables", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据集" });
    const params = request.params as { datasetId?: string };
    const spaceId = readSpaceId(request);
    try {
      const datasets = await listDataDatasets(token, spaceId);
      const dataset = datasets.find((item) => item.id === params.datasetId);
      if (!dataset)
        return reply.code(404).send({ ok: false, error: "数据集不存在" });
      const tables =
        dataset.tables?.length
          ? dataset.tables
          : await listDatasetTables(token, spaceId, dataset.id);
      return { ok: true, tables };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/preview", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      datasetId?: string;
      tableId?: string;
      networkId?: string;
      mapping?: ImportMapping;
      sheetName?: string;
      allowFallback?: boolean;
    };
    if (!body.datasetId || !body.networkId) {
      return reply
        .code(400)
        .send({ ok: false, error: "缺少 datasetId 或 networkId" });
    }
    const spaceId = body.spaceId ?? "default";
    const sheetName = String(body.sheetName ?? "").trim();
    try {
      const datasets = await listDataDatasets(token, spaceId);
      const dataset = datasets.find((item) => item.id === body.datasetId);
      if (!dataset)
        return reply.code(404).send({ ok: false, error: "数据集不存在" });
      const tables =
        dataset.tables?.length
          ? dataset.tables
          : await listDatasetTables(token, spaceId, dataset.id).catch(() => []);
      const requestedTableId = resolveDatasetTableId(dataset.id, body.tableId);
      const table = requestedTableId
        ? tables.find((item) => item.id === requestedTableId)
        : tables.length === 1
          ? tables[0]
          : undefined;
      if (requestedTableId && !table)
        return reply.code(404).send({ ok: false, error: "目标表不存在" });
      if (!table && tables.length > 1 && !sheetName)
        return reply.code(409).send({
          ok: false,
          error: "当前数据集包含多张表，请选择 tableId",
          tables,
        });
      const sheets = await listDatasetSheets(token, spaceId, dataset.id).catch(
        () => [],
      );
      let mapping = body.mapping;
      let warnings: string[] = [];
      const sampledItems = table
        ? (
            await collectDatasetRecords(token, spaceId, dataset.id, {
              tableId: table.id,
              maxRecords: 400,
            })
          ).slice(0, 50)
        : sheetName
        ? (
            await collectDatasetRecords(token, spaceId, dataset.id, {
              sheetName,
              maxRecords: 400,
            })
          ).slice(0, 50)
        : (await fetchDatasetRecords(token, spaceId, dataset.id, 1, 50)).items;
      const effectiveDataset = table
        ? {
            ...dataset,
            recordCount: table.recordCount,
            targetTable: table.displayName,
          }
        : sheetName
          ? { ...dataset, targetTable: sheetName }
          : dataset;
      const profile = {
        dataset: effectiveDataset,
        total: table
          ? table.recordCount ?? sampledItems.length
          : sheetName
          ? (sheets.find((item) => item.name === sheetName)?.rowCount ??
            dataset.recordCount ??
            sampledItems.length)
          : (dataset.recordCount ?? sampledItems.length),
        sampled: sampledItems.length,
        fields: profileRecords(sampledItems),
      };
      const suggestion = await suggestMappingByProfile(
        token,
        body.networkId,
        profile,
        { allowFallback: body.allowFallback === true },
      );
      const resolvedMapping =
        mapping && mapping.objects.length > 0 ? mapping : suggestion.mapping;
      mapping = resolvedMapping;
      warnings = mapping === suggestion.mapping ? suggestion.warnings : [];
      const transformed = transformRecords(
        sampledItems, resolvedMapping,
        new Map(suggestion.objectTypes.map((item) => [item.id, item.primaryKeys])),
      );
      const datasetLabel = table
        ? `数据集「${dataset.name}」·表「${table.displayName}」`
        : sheetName
          ? `数据集「${dataset.name}」·工作表「${sheetName}」`
          : `数据集「${dataset.name}」`;
      return {
        ok: true,
        dataset: effectiveDataset,
        table: table ?? null,
        tables,
        sheets,
        sheetName,
        mapping,
        objectTypes: suggestion.objectTypes,
        sourceFields: profile.fields,
        warnings,
        rows: sampledItems,
        watermarkCandidates: watermarkCandidates(profile),
        lastImport: findLastImport(body.networkId, datasetLabel),
        stats: transformed.stats,
        documents: Object.fromEntries(
          Object.entries(transformed.documents).map(([key, docs]) => [
            key,
            docs.slice(0, 10),
          ]),
        ),
        issues: transformed.issues.slice(0, 50),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/rows", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取数据" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      datasetId?: string;
      tableId?: string;
      sheetName?: string;
      limit?: number;
    };
    if (!body.datasetId) {
      return reply.code(400).send({ ok: false, error: "缺少 datasetId" });
    }
    const spaceId = body.spaceId ?? "default";
    const sheetName = String(body.sheetName ?? "").trim();
    const limit = Math.min(Math.max(Number(body.limit ?? 50), 1), 200);
    try {
      let items: Array<Record<string, unknown>> = [];
      if (body.tableId) {
        items = (
          await fetchDatasetRecords(
            token,
            spaceId,
            body.datasetId,
            1,
            limit,
            body.tableId,
          )
        ).items;
      } else if (sheetName) {
        items = await collectDatasetRecords(token, spaceId, body.datasetId, {
          sheetName,
          maxRecords: limit,
        });
      } else {
        items = (
          await fetchDatasetRecords(token, spaceId, body.datasetId, 1, limit)
        ).items;
        if (items.length === 0) {
          const sheets = await listDatasetSheets(token, spaceId, body.datasetId).catch(
            () => [],
          );
          for (const sheet of sheets) {
            if (items.length >= limit) break;
            const rows = await collectDatasetRecords(token, spaceId, body.datasetId, {
              sheetName: sheet.name,
              maxRecords: limit - items.length,
            }).catch(() => []);
            items = items.concat(rows);
          }
        }
      }
      return { ok: true, rows: items.slice(0, limit) };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/import", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      datasetId?: string;
      tableId?: string;
      networkId?: string;
      mapping?: ImportMapping;
      writeMode?: string;
      watermarkField?: string;
      watermarkValue?: string;
      sheetName?: string;
    };
    if (
      !body.datasetId ||
      !body.networkId ||
      !body.mapping ||
      body.mapping.objects.length === 0
    ) {
      return reply
        .code(400)
        .send({ ok: false, error: "缺少 datasetId / networkId / mapping" });
    }
    const spaceId = body.spaceId ?? "default";
    try {
      const datasets = await listDataDatasets(token, spaceId);
      const dataset = datasets.find((item) => item.id === body.datasetId);
      if (!dataset)
        return reply.code(404).send({ ok: false, error: "数据集不存在" });
      const report = await importDataset(
        token,
        spaceId,
        dataset,
        body.networkId,
        body.mapping,
        {
          ...readImportOptions(body),
          tableId: body.tableId,
        },
      );
      return { ok: report.ok, report };
    } catch (error) {
      return reply.code(error instanceof ImportOptionsError ? 400 : 502)
        .send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/merge", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能合并导入数据" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      networkId?: string;
      mapping?: ImportMapping;
      sheets?: Array<{ datasetId?: string; tableId?: string; sheetName?: string; label?: string }>;
      writeMode?: string;
      watermarkField?: string;
      watermarkValue?: string;
    };
    const sheets = (body.sheets ?? [])
      .filter((sheet) => Boolean(sheet.datasetId))
      .map((sheet) => ({
        datasetId: String(sheet.datasetId),
        tableId: sheet.tableId,
        sheetName: sheet.sheetName,
        label: sheet.label,
      }));
    if (!body.networkId || sheets.length < 2) {
      return reply
        .code(400)
        .send({ ok: false, error: "缺少 networkId / 至少两个数据集" });
    }
    try {
      const result = await importMergedSheets(
        token,
        body.spaceId ?? "default",
        body.networkId,
        sheets,
        body.mapping,
        readImportOptions(body),
      );
      return { ok: result.report.ok, joinKey: result.joinKey, sourceCount: result.sourceCount, recordCount: result.recordCount, links: result.links, report: result.report };
    } catch (error) {
      const message = dataImportError(error);
      const isInputError = error instanceof ImportOptionsError || /没有可用于合并的公共列|至少需要两个数据集/.test(message);
      return reply.code(isInputError ? 400 : 502).send({ ok: false, error: message });
    }
  });

  app.get("/data/instance-relations", async (request) => {
    const { networkId, asOf } = request.query as {
      networkId?: string;
      asOf?: string;
    };
    return {
      ok: true,
      enabled: instanceRelationsEnabled(),
      items: networkId
        ? await listInstanceRelations(networkId, asOf || undefined)
        : [],
    };
  });

  app.post("/data/instance-relations", async (request, reply) => {
    const body = (request.body ?? {}) as {
      networkId?: string;
      relations?: Array<{
        relationTypeId?: string;
        sourceTypeId?: string;
        sourceInstanceId?: string;
        targetTypeId?: string;
        targetInstanceId?: string;
        properties?: Record<string, unknown>;
        validFrom?: string | null;
        validTo?: string | null;
      }>;
    };
    if (!body.networkId || !Array.isArray(body.relations)) {
      return reply.code(400).send({ ok: false, error: "缺少 networkId / relations" });
    }
    const items = body.relations
      .filter(
        (item) =>
          item.relationTypeId &&
          item.sourceTypeId &&
          item.sourceInstanceId &&
          item.targetTypeId &&
          item.targetInstanceId,
      )
      .map((item) => ({
        relationTypeId: String(item.relationTypeId),
        sourceTypeId: String(item.sourceTypeId),
        sourceInstanceId: String(item.sourceInstanceId),
        targetTypeId: String(item.targetTypeId),
        targetInstanceId: String(item.targetInstanceId),
        properties: item.properties,
        validFrom: item.validFrom ? String(item.validFrom) : null,
        validTo: item.validTo ? String(item.validTo) : null,
      }));
    try {
      const written = await addInstanceRelations(body.networkId, items);
      return { ok: true, written };
    } catch (error) {
      return reply.code(400).send({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });

  app.put("/data/instance-relations/:id", async (request, reply) => {
    const { id } = request.params as { id: string };
    const { networkId } = request.query as { networkId?: string };
    const body = (request.body ?? {}) as {
      relationTypeId?: string;
      sourceTypeId?: string;
      sourceInstanceId?: string;
      targetTypeId?: string;
      targetInstanceId?: string;
      properties?: Record<string, unknown>;
      validFrom?: string | null;
      validTo?: string | null;
    };
    if (!networkId) {
      return reply.code(400).send({ ok: false, error: "缺少 networkId" });
    }
    try {
      const updated = await updateInstanceRelation(networkId, id, {
        ...(body.relationTypeId ? { relationTypeId: String(body.relationTypeId) } : {}),
        ...(body.sourceTypeId ? { sourceTypeId: String(body.sourceTypeId) } : {}),
        ...(body.sourceInstanceId
          ? { sourceInstanceId: String(body.sourceInstanceId) }
          : {}),
        ...(body.targetTypeId ? { targetTypeId: String(body.targetTypeId) } : {}),
        ...(body.targetInstanceId
          ? { targetInstanceId: String(body.targetInstanceId) }
          : {}),
        ...(body.properties !== undefined ? { properties: body.properties } : {}),
        ...(body.validFrom !== undefined
          ? { validFrom: body.validFrom ? String(body.validFrom) : null }
          : {}),
        ...(body.validTo !== undefined
          ? { validTo: body.validTo ? String(body.validTo) : null }
          : {}),
      });
      return { ok: Boolean(updated), item: updated };
    } catch (error) {
      return reply.code(400).send({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });

  app.post("/data/instance-relations/:id/restore", async (request, reply) => {
    const { id } = request.params as { id: string };
    const { networkId } = request.query as { networkId?: string };
    if (!networkId) {
      return reply.code(400).send({ ok: false, error: "缺少 networkId" });
    }
    try {
      const restored = await restoreInstanceRelation(networkId, id);
      return { ok: Boolean(restored), item: restored };
    } catch (error) {
      return reply.code(400).send({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });

  app.delete("/data/instance-relations/:id", async (request, reply) => {
    const { id } = request.params as { id: string };
    const { networkId } = request.query as { networkId?: string };
    if (!networkId) {
      return reply.code(400).send({ ok: false, error: "缺少 networkId" });
    }
    const deleted = await deleteInstanceRelation(networkId, id);
    return { ok: deleted };
  });

  app.post("/data/sheet-links", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply.code(401).send({ ok: false, error: "需要登录平台后才能探测关系" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      datasets?: Array<{ datasetId?: string; tableId?: string; label?: string }>;
    };
    const datasets = (body.datasets ?? []).filter((item) => Boolean(item.datasetId));
    if (datasets.length < 2) {
      return reply.code(400).send({ ok: false, error: "至少需要两个数据集" });
    }
    try {
      const tables = await Promise.all(
        datasets.map((item) =>
          collectDatasetRecords(token, body.spaceId ?? "default", String(item.datasetId), {
            tableId: item.tableId,
          }).then((rows) => rows.map((row) => ({ ...row }))),
        ),
      );
      const links = detectSheetLinks(
        datasets.map((item, index) => ({
          datasetId: String(item.datasetId),
          label: item.label ?? String(item.datasetId),
          rows: tables[index],
        })),
      );
      return { ok: true, links };
    } catch (error) {
      return reply.code(502).send({
        ok: false,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  });

  app.get("/data/imports", async () => ({    ok: true,
    items: listImportHistory(),
  }));

  app.get("/data/provenance", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能查看数据溯源" });
    const networkId = String(
      (request.query as { networkId?: string }).networkId ?? "",
    ).trim();
    if (!networkId)
      return reply.code(400).send({ ok: false, error: "缺少 networkId" });
    try {
      return {
        ok: true,
        provenance: await buildNetworkProvenance(token, networkId),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/relation-mappings", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const networkId = String(
      (request.query as { networkId?: string }).networkId ?? "",
    ).trim();
    if (!networkId)
      return reply.code(400).send({ ok: false, error: "缺少 networkId" });
    try {
      return { ok: true, items: await listRelationMappings(token, networkId) };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/relation-mapping", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const body = (request.body ?? {}) as {
      networkId?: string;
      relationTypeId?: string;
      sourceProperty?: string;
      targetProperty?: string;
      autoCreate?: boolean;
      validFromProperty?: string;
      validToProperty?: string;
    };
    const networkId = String(body.networkId ?? "").trim();
    const relationTypeId = String(body.relationTypeId ?? "").trim();
    const sourceProperty = String(body.sourceProperty ?? "").trim();
    const targetProperty = String(body.targetProperty ?? "").trim();
    if (!networkId || !relationTypeId || !sourceProperty || !targetProperty) {
      return reply.code(400).send({
        ok: false,
        error:
          "缺少 networkId / relationTypeId / sourceProperty / targetProperty",
      });
    }
    try {
      const result = await ensureRelationMapping(
        token,
        networkId,
        relationTypeId,
        sourceProperty,
        targetProperty,
        {
          autoCreate: body.autoCreate !== false,
          validFromProperty: body.validFromProperty,
          validToProperty: body.validToProperty,
        },
      );
      return {
        ok: true,
        item: result.mapping,
        createdProperties: result.createdProperties,
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  type UploadedFile = { fileName: string; buffer: Buffer };

  const readMultipart = async (request: {
    parts: () => AsyncIterable<unknown>;
  }): Promise<{ file?: UploadedFile; fields: Record<string, string> }> => {
    const fields: Record<string, string> = {};
    let file: UploadedFile | undefined;
    for await (const raw of request.parts()) {
      const part = raw as {
        type: string;
        fieldname: string;
        filename?: string;
        value?: unknown;
        toBuffer?: () => Promise<Buffer>;
      };
      if (part.type === "file" && typeof part.toBuffer === "function") {
        if (!file && part.filename) {
          file = { fileName: part.filename, buffer: await part.toBuffer() };
        } else {
          await part.toBuffer();
        }
        continue;
      }
      if (part.type === "field" && typeof part.value === "string") {
        fields[part.fieldname] = part.value;
      }
    }
    return { file, fields };
  };

  const readImportOptions = (body: {
    writeMode?: string;
    replaceScope?: string;
    watermarkField?: string;
    watermarkValue?: string;
    sheetName?: string;
    excludeIndexes?: unknown;
    overrides?: unknown;
  }): ImportOptions => {
    // Legacy clients defaulted to replace for per-key writes. Never silently
    // turn a request from an old tab into deletion of every instance.
    if (body.writeMode === "replace" && body.replaceScope !== "all") {
      throw new ImportOptionsError("请刷新页面后重新选择全量替换。直接调用接口时需指定 replaceScope=all。");
    }
    const writeMode = body.writeMode === "replace" ? "replace" : "upsert";
    const field = String(body.watermarkField ?? "").trim();
    const value = String(body.watermarkValue ?? "").trim();
    const sheetName = String(body.sheetName ?? "").trim();
    const excludeIndexes = Array.isArray(body.excludeIndexes)
      ? (body.excludeIndexes as unknown[])
          .map((item) => Number(item))
          .filter((item) => Number.isInteger(item) && item >= 0)
      : undefined;
    const overrides =
      body.overrides && typeof body.overrides === "object"
        ? (body.overrides as Record<number, Record<string, unknown>>)
        : undefined;
    const extra = {
      ...(excludeIndexes && excludeIndexes.length > 0 ? { excludeIndexes } : {}),
      ...(overrides && Object.keys(overrides).length > 0 ? { overrides } : {}),
    };
    if (writeMode !== "upsert")
      return sheetName ? { writeMode, sheetName, ...extra } : { writeMode, ...extra };
    return {
      writeMode,
      watermark: field ? { field, value: value || undefined } : undefined,
      sheetName: sheetName || undefined,
      ...extra,
    };
  };

  app.get("/data/report-graphs", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能读取报文图谱" });
    try {
      return {
        ok: true,
        reportGraphs: await listReportGraphs(token, readSpaceId(request)),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/report-graph/preview", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能预览报文图谱" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      networkId?: string;
      graphId?: string;
      recordType?: string;
      mapping?: ImportMapping;
      allowFallback?: boolean;
    };
    const spaceId = String(body.spaceId ?? "").trim() || "default";
    const networkId = String(body.networkId ?? "").trim();
    const graphId = String(body.graphId ?? "").trim();
    const recordType = readReportGraphRecordType(body.recordType);
    if (!networkId || !graphId || !recordType) {
      return reply.code(400).send({
        ok: false,
        error: "缺少 networkId / graphId / recordType",
      });
    }
    try {
      const graphs = await listReportGraphs(token, spaceId);
      const graph = graphs.find((item) => item.id === graphId);
      if (!graph) {
        return reply.code(404).send({ ok: false, error: "报文图谱库不存在" });
      }
      const page = await fetchReportGraphRecordPage(
        token,
        spaceId,
        graphId,
        recordType,
        1,
        200,
      );
      const sampledItems = page.items.slice(0, 50);
      const recordLabel = REPORT_GRAPH_RECORD_LABELS[recordType];
      const dataset = {
        id: `report_graph:${graph.id}:${recordType}`,
        name: `${graph.name} · ${recordLabel}`,
        dataType: `report_graph_${recordType}`,
        description: graph.description || "报文图谱抽取结果",
        recordCount: page.total,
        targetTable: recordLabel,
      };
      const profile = {
        dataset,
        total: page.total,
        sampled: sampledItems.length,
        fields: profileRecords(sampledItems),
      };
      const suggestion = await suggestMappingByProfile(
        token,
        networkId,
        profile,
        { allowFallback: body.allowFallback === true },
      );
      const resolvedMapping =
        body.mapping && body.mapping.objects.length > 0
          ? body.mapping
          : suggestion.mapping;
      const transformed = transformRecords(
        sampledItems,
        resolvedMapping,
        new Map(suggestion.objectTypes.map((item) => [item.id, item.primaryKeys])),
      );
      return {
        ok: true,
        dataset,
        mapping: resolvedMapping,
        objectTypes: suggestion.objectTypes,
        sourceFields: profile.fields,
        warnings:
          resolvedMapping === suggestion.mapping ? suggestion.warnings : [],
        rows: sampledItems,
        watermarkCandidates: watermarkCandidates(profile),
        lastImport: findLastImport(
          networkId,
          `报文图谱「${graph.name}」·${recordLabel}`,
        ),
        stats: transformed.stats,
        documents: Object.fromEntries(
          Object.entries(transformed.documents).map(([key, docs]) => [
            key,
            docs.slice(0, 10),
          ]),
        ),
        issues: transformed.issues.slice(0, 50),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/report-graph/import", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入报文图谱" });
    const body = (request.body ?? {}) as {
      spaceId?: string;
      networkId?: string;
      graphId?: string;
      recordType?: string;
      mapping?: ImportMapping;
      writeMode?: string;
      replaceScope?: string;
      watermarkField?: string;
      watermarkValue?: string;
      sheetName?: string;
      excludeIndexes?: unknown;
      overrides?: unknown;
    };
    const spaceId = String(body.spaceId ?? "").trim() || "default";
    const networkId = String(body.networkId ?? "").trim();
    const graphId = String(body.graphId ?? "").trim();
    const recordType = readReportGraphRecordType(body.recordType);
    const mapping = body.mapping;
    if (
      !networkId ||
      !graphId ||
      !recordType ||
      !mapping ||
      !Array.isArray(mapping.objects) ||
      mapping.objects.length === 0
    ) {
      return reply.code(400).send({
        ok: false,
        error: "缺少 networkId / graphId / recordType / mapping",
      });
    }
    try {
      const graphs = await listReportGraphs(token, spaceId);
      const graph = graphs.find((item) => item.id === graphId);
      if (!graph) {
        return reply.code(404).send({ ok: false, error: "报文图谱库不存在" });
      }
      const report = await importReportGraph(
        token,
        spaceId,
        graph,
        recordType,
        networkId,
        mapping,
        readImportOptions(body),
      );
      return { ok: report.ok, report };
    } catch (error) {
      return reply.code(error instanceof ImportOptionsError ? 400 : 502)
        .send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/file/preview", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    try {
      const { file, fields } = await readMultipart(
        request as unknown as { parts: () => AsyncIterable<unknown> },
      );
      const networkId = (fields.networkId ?? "").trim();
      if (!file)
        return reply.code(400).send({ ok: false, error: "缺少上传文件" });
      if (!networkId)
        return reply.code(400).send({ ok: false, error: "缺少 networkId" });
      const tables = await extractRecords(file.fileName, file.buffer);
      const table = tables
        .filter((item) => item.records.length > 0)
        .sort(
          (left, right) =>
            right.headers.length - left.headers.length ||
            right.records.length - left.records.length,
        )[0];
      if (!table) {
        return reply.code(400).send({
          ok: false,
          error: "文件里没有解析到数据行（仅支持 Excel / CSV，且需要有表头）",
        });
      }
      const sampled = Math.min(200, table.records.length);
      const profile = {
        dataset: {
          id: "file",
          name: file.fileName,
          dataType: "tabular",
          description: "本地文件",
          recordCount: table.records.length,
          targetTable: table.name,
        },
        total: table.records.length,
        sampled,
        fields: profileRecords(table.records.slice(0, sampled)),
      };
      const suggestion = await suggestMappingByProfile(
        token,
        networkId,
        profile,
      );
      let mapping: ImportMapping | undefined;
      if (fields.mapping) {
        try {
          const parsed = JSON.parse(fields.mapping) as ImportMapping;
          if (Array.isArray(parsed.objects) && parsed.objects.length > 0) {
            mapping = parsed;
          }
        } catch {
          return reply
            .code(400)
            .send({ ok: false, error: "mapping 不是合法 JSON" });
        }
      }
      const resolvedMapping = mapping ?? suggestion.mapping;
      const transformed = transformRecords(
        table.records.slice(0, 50),
        resolvedMapping,
        new Map(suggestion.objectTypes.map((item) => [item.id, item.primaryKeys])),
      );
      const fileNameLabel = `文件「${file.fileName}」`;
      return {
        ok: true,
        fileName: file.fileName,
        sheetName: table.name,
        watermarkCandidates: watermarkCandidates(profile),
        lastImport: findLastImport(networkId, fileNameLabel),
        headers: table.headers,
        rows: table.records.length,
        sampleRows: table.records.slice(0, 20),
        profile,
        sourceFields: profile.fields,
        mapping: resolvedMapping,
        objectTypes: suggestion.objectTypes,
        warnings:
          resolvedMapping === suggestion.mapping ? suggestion.warnings : [],
        stats: transformed.stats,
        documents: Object.fromEntries(
          Object.entries(transformed.documents).map(([key, docs]) => [
            key,
            docs.slice(0, 10),
          ]),
        ),
        issues: transformed.issues.slice(0, 50),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/file/import", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    try {
      const { file, fields } = await readMultipart(
        request as unknown as { parts: () => AsyncIterable<unknown> },
      );
      const networkId = (fields.networkId ?? "").trim();
      if (!file)
        return reply.code(400).send({ ok: false, error: "缺少上传文件" });
      if (!networkId)
        return reply.code(400).send({ ok: false, error: "缺少 networkId" });
      let mapping: ImportMapping | undefined;
      if (fields.mapping) {
        try {
          mapping = JSON.parse(fields.mapping) as ImportMapping;
        } catch {
          return reply
            .code(400)
            .send({ ok: false, error: "mapping 不是合法 JSON" });
        }
      }
      if (
        !mapping ||
        !Array.isArray(mapping.objects) ||
        mapping.objects.length === 0
      ) {
        return reply.code(400).send({ ok: false, error: "缺少 mapping" });
      }
      const report = await importFileRecords(
        token,
        file.fileName,
        file.buffer,
        networkId,
        mapping,
        readImportOptions(fields),
      );
      return { ok: report.ok, report };
    } catch (error) {
      return reply.code(error instanceof ImportOptionsError ? 400 : 502)
        .send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/connections", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    try {
      return { ok: true, connections: await listDataConnections(token) };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/data/connections/:catalogId/tables", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const catalogId = String(
      (request.params as { catalogId?: string }).catalogId ?? "",
    ).trim();
    if (!catalogId)
      return reply.code(400).send({ ok: false, error: "缺少 catalogId" });
    try {
      return { ok: true, tables: await listConnectionTables(token, catalogId) };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/connection/preview", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const body = (request.body ?? {}) as {
      networkId?: string;
      catalogId?: string;
      resourceId?: string;
      tableName?: string;
      mapping?: ImportMapping;
    };
    const networkId = String(body.networkId ?? "").trim();
    const catalogId = String(body.catalogId ?? "").trim();
    const resourceId = String(body.resourceId ?? "").trim();
    const tableName = String(body.tableName ?? "").trim() || resourceId;
    if (!networkId || !catalogId || !resourceId) {
      return reply
        .code(400)
        .send({ ok: false, error: "缺少 networkId / catalogId / resourceId" });
    }
    try {
      const preview = await previewTable(
        token,
        networkId,
        catalogId,
        resourceId,
        tableName,
        body.mapping,
      );
      return {
        ok: true,
        ...preview,
        sourceFields: preview.profile.fields,
        watermarkCandidates: watermarkCandidates(preview.profile),
        lastImport: findLastImport(networkId, `数据库表 ${tableName}`),
      };
    } catch (error) {
      return reply.code(502).send({ ok: false, error: dataImportError(error) });
    }
  });

  app.post("/data/connection/import", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token)
      return reply
        .code(401)
        .send({ ok: false, error: "需要登录平台后才能导入数据" });
    const body = (request.body ?? {}) as {
      networkId?: string;
      catalogId?: string;
      resourceId?: string;
      tableName?: string;
      mapping?: ImportMapping;
      writeMode?: string;
      watermarkField?: string;
      watermarkValue?: string;
    };
    const networkId = String(body.networkId ?? "").trim();
    const catalogId = String(body.catalogId ?? "").trim();
    const resourceId = String(body.resourceId ?? "").trim();
    const tableName = String(body.tableName ?? "").trim() || resourceId;
    const mapping = body.mapping;
    if (!networkId || !catalogId || !resourceId) {
      return reply
        .code(400)
        .send({ ok: false, error: "缺少 networkId / catalogId / resourceId" });
    }
    if (
      !mapping ||
      !Array.isArray(mapping.objects) ||
      mapping.objects.length === 0
    ) {
      return reply.code(400).send({ ok: false, error: "缺少 mapping" });
    }
    try {
      const report = await importTableRecords(
        token,
        networkId,
        catalogId,
        resourceId,
        tableName,
        mapping,
        readImportOptions(body),
      );
      return { ok: report.ok, report };
    } catch (error) {
      return reply.code(error instanceof ImportOptionsError ? 400 : 502)
        .send({ ok: false, error: dataImportError(error) });
    }
  });

  app.get("/settings", async () => settingsSummary());

  app.put("/settings", async (request, reply) => {
    const body = (request.body ?? {}) as SettingsBody;
    const mode = body.mode === "platform" ? "platform" : "manual";

    if (mode === "platform") {
      const platformModel = (body.platformModel ?? "").trim();
      if (!platformModel) {
        reply.code(400);
        return { ok: false, errors: ["请选择平台已配置的模型"] };
      }
      writeStoredSettings({
        mode: "platform",
        platformModel,
        platformModelName:
          (body.platformModelName ?? "").trim() || platformModel,
      });
      return settingsSummary();
    }

    const baseUrl = (body.baseUrl ?? "").trim();
    const model = (body.model ?? "").trim();
    const apiKeyInput = (body.apiKey ?? "").trim();

    if (!baseUrl || !model) {
      reply.code(400);
      return { ok: false, errors: ["请填写接口地址与模型名称"] };
    }
    if (!isHttpUrl(baseUrl)) {
      reply.code(400);
      return { ok: false, errors: ["接口地址必须是 http(s) URL"] };
    }

    const fallbackKey =
      readStoredSettings()?.apiKey ?? readEnvSettings()?.apiKey ?? "";
    const apiKey = apiKeyInput || fallbackKey;
    if (!apiKey) {
      reply.code(400);
      return { ok: false, errors: ["请填写 API Key"] };
    }

    writeStoredSettings({ mode: "manual", baseUrl, model, apiKey });
    return settingsSummary();
  });

  app.delete("/settings", async () => {
    clearStoredSettings();
    return settingsSummary();
  });

  app.post("/settings/test", async (request, reply) => {
    const body = (request.body ?? {}) as SettingsBody;
    const settings = readModelSettings();

    if (settings?.mode === "platform" || body.mode === "platform") {
      const token = readToken(
        request as unknown as { headers: Record<string, unknown> },
      );
      const platformModel = (
        body.platformModel ??
        settings?.platformModel ??
        ""
      ).trim();
      if (!token) {
        reply.code(401);
        return { ok: false, error: "需要登录平台后才能测试平台模型" };
      }
      if (!platformModel) {
        reply.code(400);
        return { ok: false, error: "请先选择平台模型" };
      }
      const platformName = (
        body.platformModelName ??
        settings?.platformModelName ??
        platformModel
      ).trim();
      const platformResult = await testPlatformConnection(
        token,
        platformName,
        platformModel,
      );
      if (!platformResult.ok) {
        reply.code(400);
        return { ok: false, error: platformResult.error };
      }
      return { ok: true, latencyMs: platformResult.latencyMs };
    }

    const result = await testLlmConnection({
      baseUrl: body.baseUrl?.trim(),
      model: body.model?.trim(),
      apiKey: body.apiKey?.trim(),
    });
    if (!result.ok) {
      reply.code(400);
      return { ok: false, error: result.error };
    }
    return { ok: true, latencyMs: result.latencyMs };
  });

  app.post("/chat", async (request, reply) => {
    const body = (request.body ?? {}) as ChatBody;
    const rawMessages = Array.isArray(body.messages) ? body.messages : [];
    const messages = rawMessages
      .filter((item) => item && typeof item.content === "string")
      .map((item) => ({
        role: item.role === "assistant" ? "assistant" : "user",
        content: item.content,
      }));

    const draftResult = body.draft ? normalizeIr(body.draft) : null;
    const draft = draftResult?.ok ? draftResult.ir : undefined;

    reply.raw.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });
    const writeEvent = (event: Record<string, unknown>) => {
      reply.raw.write(`data: ${JSON.stringify(event)}\n\n`);
    };

    const modelSettings = readModelSettings();
    const chatToken = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    const platformMode =
      modelSettings?.mode === "platform" &&
      Boolean(modelSettings.platformModel);

    if (platformMode && !chatToken) {
      const fallback =
        "平台模型模式需要登录平台后才能使用，请先登录再打开「智能构建」。";
      for (const text of splitForStreaming(fallback)) {
        writeEvent({ type: "delta", text });
        await sleep(10);
      }
      writeEvent({ type: "done", warnings: [] });
      reply.raw.end();
      return;
    }

    if (!platformMode && !isLlmConfigured()) {
      const fallback =
        "还没有配置模型连接。默认应使用平台「模型配置」里的模型；也可以在抽屉右上角的设置里手动填写接口地址、模型名和 API Key。";
      for (const text of splitForStreaming(fallback)) {
        writeEvent({ type: "delta", text });
        await sleep(10);
      }
      writeEvent({ type: "done", warnings: [] });
      reply.raw.end();
      return;
    }

    writeEvent({
      type: "status",
      stage: "thinking",
      text: "正在阅读当前草案并理解你的要求…",
    });

    let firstToken = true;
    const onDelta = (text: string) => {
      if (firstToken) {
        firstToken = false;
        writeEvent({
          type: "status",
          stage: "replying",
          text: "正在说明修改方案…",
        });
      }
      writeEvent({ type: "delta", text });
    };
    const llmResult =
      platformMode && modelSettings?.platformModel
        ? await chatWithDraftPlatformStream(
            chatToken,
            (
              modelSettings.platformModelName ?? modelSettings.platformModel
            ).trim(),
            modelSettings.platformModel,
            messages,
            draft,
            onDelta,
          )
        : await chatWithDraftStream(messages, draft, onDelta);

    if (!llmResult.ok) {
      const fallback = `模型调用失败（${llmResult.error}），请检查「模型连接」设置后重试。`;
      for (const text of splitForStreaming(fallback)) {
        writeEvent({ type: "delta", text });
        await sleep(10);
      }
      writeEvent({ type: "done", warnings: [] });
      reply.raw.end();
      return;
    }

    // ops 模式：模型只给原子操作，服务端确定性执行，避免「嘴上删了、草案没变」。
    let applied: string[] = [];
    let warnings: string[] = [];
    let nextIr: OntologyIr | undefined;
    const clarifications = llmResult.clarifications ?? [];
    const hasOps = Array.isArray(llmResult.ops) && llmResult.ops.length > 0;

    if (hasOps) {
      writeEvent({
        type: "status",
        stage: "applying",
        text: "正在把修改写入草案…",
      });
      const base: OntologyIr = draft ?? {
        networkId: "kn_generated",
        networkName: "新建知识网络",
        description: "",
        objectTypes: [],
        relations: [],
        conceptGroups: [],
      };
      const result = applyIrOps(base, llmResult.ops);
      applied = result.applied;
      warnings = result.warnings;
      if (applied.length > 0) {
        const deduped = dedupeRelations(result.ir.relations);
        nextIr =
          deduped.removed > 0
            ? { ...result.ir, relations: deduped.relations }
            : result.ir;
        if (deduped.removed > 0) {
          warnings = [...warnings, dedupeWarning(deduped) as string];
        }
      } else {
        warnings = ["模型没有给出可执行的修改，草案保持不变", ...warnings];
      }
    } else if (llmResult.ir) {
      const normalized = normalizeIr(llmResult.ir);
      if (normalized.ok) {
        nextIr = normalized.ir;
        warnings = normalized.warnings;
      } else {
        warnings = ["模型返回的草案格式不合法，已忽略"];
      }
    }

    writeEvent({ type: "done", ir: nextIr, applied, warnings, clarifications });
    reply.raw.end();
  });

  // ---- 流式构建（NDJSON：逐条回传阶段进度与最终草案） ----
  app.post("/analyze/stream", async (request, reply) => {
    const analysisStartedAt = new Date();
    reply.raw.writeHead(200, {
      "content-type": "application/x-ndjson; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    });
    const send = (event: Record<string, unknown>) => {
      if (!reply.raw.writableEnded && !reply.raw.destroyed) {
        reply.raw.write(JSON.stringify(event) + "\n");
      }
    };
    try {
      send({
        type: "step",
        id: "parse",
        status: "running",
        label: "解析上传文件",
        labelKey: "copilotStepParse",
      });
      const reportPieces: string[] = [];
      const dataPieces: string[] = [];
      const plainPieces: string[] = [];
      const tables: ExtractedTable[] = [];
      const evidenceSources: EvidenceSource[] = [];
      const sqlSchemas: Schema[] = [];
      const fileNames: string[] = [];
      const fileErrors: string[] = [];
      let networkName = "";
      let pastedText = "";

      if (request.isMultipart()) {
        for await (const part of request.parts()) {
          if (part.type === "file") {
            const buffer = await part.toBuffer();
            if (/\.(sql|ddl)$/i.test(part.filename)) {
              try {
                const parsed = parseSqlSchema(buffer.toString("utf8"));
                if (parsed.tables.length > 0) sqlSchemas.push(parsed);
              } catch {
                // 解析失败按普通文本处理
              }
            }
            try {
              const extracted = await extractDocument(part.filename, buffer);
              fileNames.push(extracted.fileName);
              const sheetTables = await extractTables(part.filename, buffer);
              tables.push(...sheetTables);
              evidenceSources.push({
                fileName: extracted.fileName,
                text: extracted.text,
              });
              const block = `## 文件：${extracted.fileName}\n${extracted.text}`;
              if (part.fieldname === "reportFiles") reportPieces.push(block);
              else if (part.fieldname === "dataFiles") dataPieces.push(block);
              else plainPieces.push(block);
            } catch (error) {
              fileErrors.push(
                error instanceof Error ? error.message : String(error),
              );
            }
          } else if (part.fieldname === "text") {
            pastedText += String(part.value ?? "");
          } else if (part.fieldname === "networkName") {
            networkName = String(part.value ?? "");
          }
        }
      } else {
        const body = (request.body ?? {}) as AnalyzeJsonBody;
        pastedText = body.text ?? "";
        networkName = body.networkName ?? "";
      }

      const mergedSchema = mergeSchemas(sqlSchemas);
      const schemaMode = mergedSchema.tables.length > 0;
      const hasTabularInput = tables.length > 0;
      const streamMasked = schemaMode ? maskSchemaSamples(mergedSchema) : null;
      const schemaBaseline = schemaMode
        ? buildSchemaBaseline(
            streamMasked?.schema ?? mergedSchema,
            networkName || fileNames[0] || "数据库知识网络",
          )
        : null;
      const schemaBrief = streamMasked ? buildSchemaBrief(streamMasked.schema) : "";
      const streamSource = schemaMode
        ? [schemaBrief, ...(pastedText.trim() ? [`## 补充说明\n${pastedText}`] : [])].join("\n\n")
        : composeAnalyzeSource({ report: reportPieces, data: dataPieces, plain: plainPieces, pasted: pastedText });
      const streamMask = maskSensitiveText(streamSource);
      const sourceText = streamMask.text;
      const streamMasking = {
        columns: streamMasked?.stats.columns ?? 0,
        values: (streamMasked?.stats.values ?? 0) + streamMask.values,
      };

      send({
        type: "step",
        id: "parse",
        status: "done",
        label: "解析上传文件",
        labelKey: "copilotStepParse",
        labelParams: {
          files: fileNames.length,
          chars: sourceText.length,
          tables: tables.length,
          failed: fileErrors.length,
        },
        detail: `${fileNames.length} 个文件 / 约 ${sourceText.length} 字${tables.length ? ` / ${tables.length} 张表` : ""}${fileErrors.length ? ` / ${fileErrors.length} 个失败` : ""}`,
      });

      let mode: "llm" | "heuristic" = "heuristic";
      let chunkTrace: ChunkTrace | null = null;
      let raw: unknown = null;
      let llmError: string | undefined;
      let platformFallback: string | undefined;
      const settings = readModelSettings();
      const token = readToken(
        request as unknown as { headers: Record<string, unknown> },
      );
      const platformAnalysis =
        settings?.mode === "platform" &&
        Boolean(settings.platformModel) &&
        Boolean(token);

      if (platformAnalysis && settings?.platformModel) {
        const modelName = (
          settings.platformModelName ?? settings.platformModel
        ).trim();
        let chunkedPlatform = false;
        if (!schemaMode && shouldChunkText(sourceText)) {
          const chunkCandidates = await resolveTextCandidates({
            text: sourceText,
            lists: [candidatesFromSchema(mergedSchema)],
            propose: async (sample) => {
              const proposed = await proposeCandidateNamesPlatform(
                token,
                modelName,
                settings.platformModel,
                sample,
              );
              return proposed.ok ? proposed.candidates : [];
            },
          });
          const chunkResult = await extractTextChunkedPlatform(
            token,
            modelName,
            settings.platformModel,
            sourceText,
            {
              candidates: chunkCandidates,
              maxCandidates: chunkCandidates.length || undefined,
            },
          );
          chunkTrace = chunkResult.trace
            ? { ...chunkResult.trace, candidates: chunkCandidates.length }
            : null;
          if (chunkResult.ok) {
            raw = chunkResult.raw;
            mode = "llm";
            chunkedPlatform = true;
          } else {
            llmError = chunkResult.error;
          }
        }
        const staged = chunkedPlatform
          ? ({ ok: false as const, error: "" })
          : await extractIrStagedWithPlatform(
          token,
          modelName,
          settings.platformModel,
          sourceText,
          (event) => {
            send({
              type: "step",
              id: event.stage,
              status: event.status,
              label:
                event.stage === "objects"
                  ? "抽取对象类与属性"
                  : event.stage === "relations"
                    ? "抽取关系类型"
                    : "抽取风险类型",
              labelKey:
                event.stage === "objects"
                  ? "copilotStepObjects"
                  : event.stage === "relations"
                    ? "copilotStepRelations"
                    : "copilotStepActions",
              detail: event.detail,
              ms: event.ms,
              error: event.error,
            });
          },
          { tabular: hasTabularInput },
        );
        if (staged.ok) {
          raw = staged.raw;
          mode = "llm";
        } else {
          llmError = staged.error;
        }
      if (schemaBaseline && raw !== null) {
        const merged = mergeLlmEnrichment(schemaBaseline.ir, raw);
        raw = merged.ir;
      }

        if (raw === null) {
          send({
            type: "step",
            id: "fallback",
            status: "running",
            label: "回退为单轮抽取",
            labelKey: "copilotStepFallback",
          });
          const result = await extractIrWithPlatform(
            token,
            modelName,
            settings.platformModel,
            sourceText,
            { tabular: hasTabularInput },
          );
          if ("raw" in result) {
            raw = result.raw;
            mode = "llm";
          } else {
            llmError = result.error;
          }
          send({
            type: "step",
            id: "fallback",
            status: "done",
            label: "回退为单轮抽取",
            labelKey: "copilotStepFallback",
          });
        }
      }

      if (raw === null && settings?.mode === "manual" && isLlmConfigured()) {
        const label = schemaMode ? "调用大模型解析数据库结构" : "调用大模型抽取对象与关系";
        const labelKey = schemaMode ? "copilotStepLlmSchema" : "copilotStepLlmExtract";
        send({ type: "step", id: "llm", status: "running", label, labelKey });
        const startedAt = Date.now();
        let chunked = false;
        if (!schemaMode && shouldChunkText(sourceText)) {
          const chunkCandidates = await resolveTextCandidates({
            text: sourceText,
            lists: [candidatesFromSchema(mergedSchema)],
            propose: async (sample) => {
              const proposed = await proposeCandidateNames(sample);
              return proposed.ok ? proposed.candidates : [];
            },
          });
          const chunkResult = await extractTextChunked(sourceText, {
            candidates: chunkCandidates,
            maxCandidates: chunkCandidates.length || undefined,
          });
          chunkTrace = chunkResult.trace
            ? { ...chunkResult.trace, candidates: chunkCandidates.length }
            : null;
          if (chunkResult.ok) {
            raw = chunkResult.raw;
            mode = "llm";
            chunked = true;
          } else {
            llmError = chunkResult.error;
          }
        }
        if (!chunked) {
          const result = schemaMode
            ? await extractIrFromSchema(sourceText)
            : await extractIrWithLlm(sourceText, { tabular: hasTabularInput });
          if ("raw" in result) {
            raw = result.raw;
            mode = "llm";
          } else {
            llmError = result.error;
          }
        }
        send({
          type: "step",
          id: "llm",
          status: "done",
          label,
          labelKey,
          ms: Date.now() - startedAt,
          ...(llmError ? { error: llmError } : {}),
        });
      }

      /** 平台模型链路不可达时，用直连模型兜底，避免用户拿到 0 关系的降级草案。 */
      if (raw === null && platformAnalysis && !schemaMode && isLlmConfigured()) {
        const label = "回退为直连模型抽取";
        send({ type: "step", id: "llmFallback", status: "running", label });
        const fallbackStartedAt = Date.now();
        const fallbackCandidates = await resolveTextCandidates({
          text: sourceText,
          lists: [candidatesFromSchema(mergedSchema)],
          propose: async (sample) => {
            const proposed = await proposeCandidateNames(sample);
            return proposed.ok ? proposed.candidates : [];
          },
        });
        const fallbackChunked = await extractTextChunked(sourceText, {
          candidates: fallbackCandidates,
          maxCandidates: fallbackCandidates.length || undefined,
        });
        chunkTrace = fallbackChunked.trace
          ? { ...fallbackChunked.trace, candidates: fallbackCandidates.length }
          : null;
        if (fallbackChunked.ok) {
          raw = fallbackChunked.raw;
          mode = "llm";
        } else {
          const single = await extractIrWithLlm(sourceText, {
            tabular: hasTabularInput,
          });
          if ("raw" in single) {
            raw = single.raw;
            mode = "llm";
          } else {
            llmError = single.error;
          }
        }
        if (raw !== null) {
          platformFallback = `平台模型不可用（${llmError ?? "连接失败"}），已自动改用直连模型抽取`;
          llmError = undefined;
          send({
            type: "step",
            id: "objects",
            status: "done",
            label: "抽取对象类与属性",
            labelKey: "copilotStepObjects",
            detail: "平台模型不可用，已用直连模型完成抽取",
          });
        }
        send({
          type: "step",
          id: "llmFallback",
          status: "done",
          label,
          ms: Date.now() - fallbackStartedAt,
          ...(raw === null && llmError ? { error: llmError } : {}),
        });
      }

      if (raw === null) {
        send({
          type: "step",
          id: "heuristic",
          status: "running",
          label: "规则模式生成草案",
          labelKey: "copilotStepHeuristic",
        });
        raw = schemaBaseline
          ? schemaBaseline.ir
          : heuristicExtract(sourceText, networkName || fileNames[0]);
        send({
          type: "step",
          id: "heuristic",
          status: "done",
          label: "规则模式生成草案",
          labelKey: "copilotStepHeuristic",
        });
      }

      send({
        type: "step",
        id: "normalize",
        status: "running",
        label: "结构校验与修复",
        labelKey: "copilotStepNormalize",
      });
      const normalized = normalizeIr(raw);
      if (!normalized.ok) {
        send({ type: "result", ok: false, errors: normalized.errors, mode });
        reply.raw.end();
        return;
      }
      const repaired = checkAndRepairIr(normalized.ir);
      const repairWarnings = repaired.issues
        .filter((issue) => issue.level === "warning")
        .map((issue) =>
          issue.fixed ? `已自动修复：${issue.message}` : issue.message,
        );
      send({
        type: "step",
        id: "normalize",
        status: "done",
        label: "结构校验与修复",
        labelKey: "copilotStepNormalize",
        labelParams: {
          issues: repaired.issues.length,
          fixed: repaired.issues.filter((issue) => issue.fixed).length,
        },
        detail: `${repaired.issues.length} 条提示 / 修复 ${repaired.issues.filter((issue) => issue.fixed).length} 处`,
      });

      const synonymMerge = mergeSynonymObjects(repaired.ir);
      if (chunkTrace) {
        chunkTrace = {
          ...chunkTrace,
          mergedObjects: synonymMerge.decisions.length,
          selfRelationsDropped: synonymMerge.droppedSelfRelations,
        };
      }
      const preparedIr = stripGeneratedActionTypes(synonymMerge.ir);
      send({
        type: "step",
        id: "bind",
        status: "running",
        label: "推断数据绑定与证据",
        labelKey: "copilotStepBind",
      });
      const binding = inferIrBindings(
        preparedIr,
        schemaMode ? [...tables, ...schemaToTables(mergedSchema)] : tables,
      );
      const namedIr = simplifyGeneratedRelationNames(binding.ir);
      const deduped = dedupeRelations(namedIr.relations);
      const constrainedIr = { ...namedIr, relations: deduped.relations };
      const audit = auditIr(constrainedIr);
      const grounded = attachEvidence(constrainedIr, evidenceSources);
      send({
        type: "step",
        id: "bind",
        status: "done",
        label: "推断数据绑定与证据",
        labelKey: "copilotStepBind",
        labelParams: {
          objects: binding.stats.boundObjects,
          total: binding.stats.objects,
          mapped: binding.stats.mappedProperties,
          properties: binding.stats.properties,
        },
        detail: `${binding.stats.boundObjects}/${binding.stats.objects} 个对象匹配来源表、${binding.stats.mappedProperties}/${binding.stats.properties} 个属性`,
      });

      const runId = recordRun({
        mode,
        settings,
        startedAt: analysisStartedAt,
        inputs: traceInputs({
          evidenceSources,
          pastedText,
          schemaBrief,
          schemaMode,
          networkName,
          fileNames,
        }),
        chunkTrace,
        quality: schemaBaseline ? { ...schemaBaseline.quality } : undefined,
        issues: repaired.issues,
        summary: {
          objects: grounded.ir.objectTypes.length,
          relations: grounded.ir.relations.length,
        },
      });
      send({
        type: "result",
        ok: true,
        mode,
        runId,
        llmError,
        files: fileNames,
        warnings: [
          ...normalized.warnings,
          ...repairWarnings,
          ...(platformFallback ? [platformFallback] : []),
          ...(synonymMerge.decisions.length
            ? [`已合并同义对象：${synonymMerge.decisions
                .slice(0, 5)
                .map((decision) => `${decision.canonicalName}←${decision.mergedNames.join("/")}`)
                .join("、")}`]
            : []),
          ...binding.warnings,
          ...fileErrors,
        ],
        ir: grounded.ir,
        masking: streamMasking,
        binding: binding.stats,
        bindingDetails: binding.details,
        evidence: grounded.stats,
        schema: schemaMode ? schemaStats(mergedSchema) : undefined,
        schemaBaseline: schemaBaseline ?? undefined,
        chunkTrace: chunkTrace ?? undefined,
        audit,
        summary: {
          objectTypes: grounded.ir.objectTypes.length,
          relations: grounded.ir.relations.length,
          conceptGroups: (grounded.ir.conceptGroups ?? []).length,
        },
      });
      reply.raw.end();
    } catch (error) {
      const rawMessage =
        error instanceof Error ? error.message : "流式构建失败";
      const message = /reach files limit/i.test(rawMessage)
        ? "单次分析选择的文件或数据表过多，请减少后重试"
        : /file too large/i.test(rawMessage)
          ? "单个分析文件超过 50 MB 上限"
          : rawMessage;
      send({
        type: "result",
        ok: false,
        error: message,
        errors: [message],
      });
      if (!reply.raw.writableEnded) reply.raw.end();
    }
  });

  app.post("/analyze", async (request, reply) => {
    const analysisStartedAt = new Date();
    const reportPieces: string[] = [];
    const dataPieces: string[] = [];
    const tables: ExtractedTable[] = [];
    const health: ExtractHealth[] = [];
    const evidenceSources: EvidenceSource[] = [];
    const plainPieces: string[] = [];
    const fileNames: string[] = [];
    const sqlSchemas: Schema[] = [];
    const fileErrors: string[] = [];
    let networkName = "";
    let pastedText = "";

    if (request.isMultipart()) {
      for await (const part of request.parts()) {
        if (part.type === "file") {
          const buffer = await part.toBuffer();
          if (/\.(sql|ddl)$/i.test(part.filename)) {
            try {
              // 数据库结构文件（DDL / mysqldump --no-data / pg_dump -s）：单独解析成 Schema，
              // 供「无业务描述、只有数据库」的场景生成本体。
              const parsed = parseSqlSchema(buffer.toString("utf8"));
              if (parsed.tables.length > 0) sqlSchemas.push(parsed);
            } catch {
              // 解析失败时不影响其他文件，后续按普通文本处理。
            }
          }
          try {
            const extracted = await extractDocument(part.filename, buffer);
            fileNames.push(extracted.fileName);
            if (extracted.health && extracted.health.length > 0)
              health.push(...extracted.health);
            const sheetTables = await extractTables(part.filename, buffer);
            tables.push(...sheetTables);
            evidenceSources.push({
              fileName: extracted.fileName,
              text: extracted.text,
            });
            for (const table of sheetTables) {
              evidenceSources.push({
                fileName: extracted.fileName,
                location: table.name,
                text: table.headers.join(" "),
              });
            }
            for (const table of sheetTables) {
              if (table.health && table.health.length > 0)
                health.push(...table.health);
            }
            const block = `## 文件：${extracted.fileName}\n${extracted.text}`;
            if (part.fieldname === "reportFiles") {
              reportPieces.push(block);
            } else if (part.fieldname === "dataFiles") {
              dataPieces.push(block);
            } else {
              plainPieces.push(block);
            }
          } catch (error) {
            // 单个文件类型不支持时只跳过该文件并给出提示，其余文件继续解析。
            fileErrors.push(
              error instanceof Error ? error.message : String(error),
            );
          }
        } else if (part.fieldname === "text") {
          pastedText += String(part.value ?? "");
        } else if (part.fieldname === "networkName") {
          networkName = String(part.value ?? "");
        }
      }
    } else {
      const body = (request.body ?? {}) as AnalyzeJsonBody;
      pastedText = body.text ?? "";
      networkName = body.networkName ?? "";
    }

    const mergedSchema = mergeSchemas(sqlSchemas);
    const schemaMode = mergedSchema.tables.length > 0;
    const hasTabularInput = tables.length > 0;
    const maskedSchema = schemaMode ? maskSchemaSamples(mergedSchema) : null;
    const schemaBaseline = schemaMode
      ? buildSchemaBaseline(
          maskedSchema?.schema ?? mergedSchema,
          networkName || fileNames[0] || "数据库知识网络",
        )
      : null;
    const schemaBrief = maskedSchema ? buildSchemaBrief(maskedSchema.schema) : "";
    const openQuestions: string[] = [];

    const composedSource = schemaMode
      ? [schemaBrief, ...(pastedText.trim() ? [`## 补充说明\n${pastedText}`] : [])].join("\n\n")
      : composeAnalyzeSource({
          report: reportPieces,
          data: dataPieces,
          plain: plainPieces,
          pasted: pastedText,
        });
    const maskedSource = maskSensitiveText(composedSource);
    const sourceText = maskedSource.text;
    const masking = {
      columns: maskedSchema?.stats.columns ?? 0,
      values: (maskedSchema?.stats.values ?? 0) + maskedSource.values,
    };
    if (!sourceText) {
      reply.code(400);
      return {
        ok: false,
        errors: fileErrors.length > 0 ? fileErrors : ["没有可分析的内容"],
      };
    }

    let mode: "llm" | "heuristic" = "heuristic";
    let chunkTrace: ChunkTrace | null = null;
    let raw: unknown = null;
    let llmError: string | undefined;

    const analysisSettings = readModelSettings();
    const analysisToken = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    const platformAnalysis =
      analysisSettings?.mode === "platform" &&
      Boolean(analysisSettings.platformModel) &&
      Boolean(analysisToken);
    const manualAnalysis =
      analysisSettings?.mode === "manual" && isLlmConfigured();

    if (platformAnalysis && analysisSettings?.platformModel) {
      const modelName = (
        analysisSettings.platformModelName ?? analysisSettings.platformModel
      ).trim();
      let chunkedPlatform = false;
      if (!schemaMode && shouldChunkText(sourceText)) {
        const chunkCandidates = await resolveTextCandidates({
          text: sourceText,
          lists: [candidatesFromSchema(mergedSchema)],
          propose: async (sample) => {
            const proposed = await proposeCandidateNamesPlatform(
              analysisToken,
              modelName,
              analysisSettings.platformModel,
              sample,
            );
            return proposed.ok ? proposed.candidates : [];
          },
        });
        const chunkResult = await extractTextChunkedPlatform(
          analysisToken,
          modelName,
          analysisSettings.platformModel,
          sourceText,
          {
            candidates: chunkCandidates,
            maxCandidates: chunkCandidates.length || undefined,
          },
        );
        chunkTrace = chunkResult.trace
          ? { ...chunkResult.trace, candidates: chunkCandidates.length }
          : null;
        if (chunkResult.ok) {
          raw = chunkResult.raw;
          mode = "llm";
          chunkedPlatform = true;
        } else {
          llmError = chunkResult.error;
        }
      }
      const stagedEnabled =
        !chunkedPlatform &&
        process.env.COPILOT_STAGED_EXTRACT !== "0" &&
        String(request.headers["x-copilot-staged"] ?? "") !== "0";
      if (stagedEnabled) {
        const staged = await extractIrStagedWithPlatform(
          analysisToken,
          modelName,
          analysisSettings.platformModel,
          sourceText,
          undefined,
          { tabular: hasTabularInput },
        );
        if (staged.ok) {
          raw = staged.raw;
          mode = "llm";
          for (const item of staged.warnings) openQuestions.push(item);
        } else {
          llmError = staged.error;
        }
      }
      if (raw === null) {
        const result = await extractIrWithPlatform(
          analysisToken,
          modelName,
          analysisSettings.platformModel,
          sourceText,
          { tabular: hasTabularInput },
        );
        if ("raw" in result) {
          raw = result.raw;
          mode = "llm";
        } else {
          llmError = result.error;
        }
      }
    } else if (schemaMode && manualAnalysis) {
      const result = await extractIrFromSchema(sourceText);
      if ("raw" in result) {
        raw = result.raw;
        mode = "llm";
      } else {
        llmError = result.error;
      }
    } else if (manualAnalysis && !schemaMode) {
      let chunked = false;
      if (shouldChunkText(sourceText)) {
        const chunkCandidates = await resolveTextCandidates({
          text: sourceText,
          lists: [candidatesFromSchema(mergedSchema)],
          propose: async (sample) => {
            const proposed = await proposeCandidateNames(sample);
            return proposed.ok ? proposed.candidates : [];
          },
        });
        const chunkResult = await extractTextChunked(sourceText, {
          candidates: chunkCandidates,
          maxCandidates: chunkCandidates.length || undefined,
        });
        chunkTrace = chunkResult.trace
          ? { ...chunkResult.trace, candidates: chunkCandidates.length }
          : null;
        if (chunkResult.ok) {
          raw = chunkResult.raw;
          mode = "llm";
          chunked = true;
        } else {
          llmError = chunkResult.error;
        }
      }
      if (!chunked) {
        const result = await extractIrWithLlm(sourceText, {
          tabular: hasTabularInput,
        });
        if ("raw" in result) {
          raw = result.raw;
          mode = "llm";
        } else {
          llmError = result.error;
        }
      }
    }

    const schemaFallback = schemaBaseline ? schemaBaseline.ir : null;

    if (schemaBaseline && raw !== null) {
      const merged = mergeLlmEnrichment(schemaBaseline.ir, raw);
      raw = merged.ir;
    }

    if (raw === null && schemaFallback) {
      raw = schemaFallback;
      if (schemaBaseline) openQuestions.push(...schemaBaseline.questions);
    } else if (raw === null) {
      raw = heuristicExtract(sourceText, networkName || fileNames[0]);
    } else if (raw && typeof raw === "object") {
      const fromLlm = (raw as { questions?: unknown }).questions;
      if (Array.isArray(fromLlm)) {
        for (const item of fromLlm.slice(0, 5)) {
          const text = String(item ?? "").trim();
          if (text) openQuestions.push(text);
        }
      }
    }

    const normalized = normalizeIr(raw);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors, mode };
    }

    const repaired = checkAndRepairIr(normalized.ir);
    const repairWarnings = repaired.issues
      .filter((issue) => issue.level === "warning")
      .map((issue) =>
        issue.fixed ? `已自动修复：${issue.message}` : issue.message,
      );

    const synonymMerge = mergeSynonymObjects(repaired.ir);
    if (chunkTrace) {
      chunkTrace = {
        ...chunkTrace,
        mergedObjects: synonymMerge.decisions.length,
        selfRelationsDropped: synonymMerge.droppedSelfRelations,
      };
    }
    const preparedIr = stripGeneratedActionTypes(synonymMerge.ir);

    if (pastedText.trim()) {
      evidenceSources.push({ fileName: "粘贴文本", text: pastedText });
    }

    const binding = inferIrBindings(
      preparedIr,
      schemaMode ? [...tables, ...schemaToTables(mergedSchema)] : tables,
    );
    const namedIr = simplifyGeneratedRelationNames(binding.ir);
    const deduped = dedupeRelations(namedIr.relations);
    const constrainedIr = { ...namedIr, relations: deduped.relations };
    const audit = auditIr(constrainedIr);
    const grounded = attachEvidence(constrainedIr, evidenceSources);

    const runId = recordRun({
      mode,
      settings: analysisSettings,
      startedAt: analysisStartedAt,
      inputs: traceInputs({
        evidenceSources,
        pastedText,
        schemaBrief,
        schemaMode,
        networkName,
        fileNames,
      }),
      chunkTrace,
      quality: schemaBaseline ? { ...schemaBaseline.quality } : undefined,
      issues: repaired.issues,
      summary: {
        objects: grounded.ir.objectTypes.length,
        relations: grounded.ir.relations.length,
      },
    });

    return {
      ok: true,
      mode,
      runId,
      llmError,
      files: fileNames,
      characters: sourceText.length,
      warnings: [
        ...normalized.warnings,
        ...repairWarnings,
        ...(synonymMerge.decisions.length
          ? [`已合并同义对象：${synonymMerge.decisions
              .slice(0, 5)
              .map((decision) => `${decision.canonicalName}←${decision.mergedNames.join("/")}`)
              .join("、")}`]
          : []),
        ...(dedupeWarning(deduped) ? [dedupeWarning(deduped) as string] : []),
        ...health.map((item) => item.message),
        ...bindingWarnings(binding.stats),
        ...binding.warnings,
        ...(grounded.stats.objects > 0 &&
        grounded.stats.objectsWithEvidence === 0
          ? ["没有在输入材料中找到对象名称的原文出处，证据引用为空"]
          : []),
      ],
      ir: grounded.ir,
      tables: tables.map((table) => ({
        name: table.name,
        headers: table.headers.slice(0, 40),
        rows: table.rows,
        headerRowCount: table.headerRowCount,
      })),
      health,
      schema: schemaMode ? schemaStats(mergedSchema) : undefined,
      schemaBaseline: schemaBaseline ?? undefined,
      chunkTrace: chunkTrace ?? undefined,
      masking,
      openQuestions,
      audit,
      binding: binding.stats,
      bindingDetails: binding.details,
      evidence: grounded.stats,
      summary: {
        objectTypes: grounded.ir.objectTypes.length,
        relations: grounded.ir.relations.length,
        conceptGroups: (grounded.ir.conceptGroups ?? []).length,
      },
    };
  });

  app.post("/ir/audit", async (request) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      return { ok: false, errors: normalized.errors };
    }
    return { ok: true, audit: auditIr(normalized.ir) };
  });

  app.post("/ir/merge-material", async (request, reply) => {
    const body = (request.body ?? {}) as { base?: unknown; incoming?: unknown };
    if (!body.base || typeof body.base !== "object" || !body.incoming || typeof body.incoming !== "object") {
      reply.code(400);
      return { ok: false, error: "缺少 base 或 incoming" };
    }
    const base = normalizeIr(body.base);
    if (!base.ok) {
      reply.code(422);
      return { ok: false, errors: base.errors };
    }
    const incoming = normalizeIr(body.incoming, { allowEmpty: true });
    if (!incoming.ok) {
      reply.code(422);
      return { ok: false, errors: incoming.errors };
    }
    const merged = mergeIrMaterial(base.ir, stripGeneratedActionTypes(incoming.ir));
    const result = normalizeIr(merged.ir);
    if (!result.ok) {
      reply.code(422);
      return { ok: false, errors: result.errors };
    }
    return { ok: true, ir: result.ir, summary: merged.summary, warnings: result.warnings };
  });

  app.post("/ir/synonyms", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    if (!body.ir || typeof body.ir !== "object") {
      reply.code(400);
      return { ok: false, error: "缺少 ir" };
    }
    const normalized = normalizeIr(body.ir, { allowEmpty: true });
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const groups = findSynonymGroups(normalized.ir);
    return { ok: true, groups, ir: normalized.ir, warnings: normalized.warnings };
  });

  app.post("/ir/merge-synonyms", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown; merges?: unknown };
    if (!body.ir || typeof body.ir !== "object") {
      reply.code(400);
      return { ok: false, error: "缺少 ir" };
    }
    const rawMerges = Array.isArray(body.merges) ? body.merges : [];
    const merges: SynonymMerge[] = [];
    for (const entry of rawMerges) {
      const record = (entry ?? {}) as { objectIds?: unknown; canonicalId?: unknown };
      const objectIds = Array.isArray(record.objectIds)
        ? record.objectIds.filter((item): item is string => typeof item === "string" && item.trim().length > 0)
        : [];
      const canonicalId = typeof record.canonicalId === "string" ? record.canonicalId.trim() : "";
      if (objectIds.length >= 2 && canonicalId && objectIds.includes(canonicalId)) {
        merges.push({ objectIds, canonicalId });
      }
    }
    if (merges.length === 0) {
      reply.code(400);
      return { ok: false, error: "没有可执行的合并项" };
    }
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const merged = mergeSynonymGroups(normalized.ir, merges);
    const result = normalizeIr(merged);
    if (!result.ok) {
      reply.code(422);
      return { ok: false, errors: result.errors };
    }
    const removed =
      (normalized.ir.objectTypes?.length ?? 0) - (result.ir.objectTypes?.length ?? 0);
    return {
      ok: true,
      ir: result.ir,
      mergedCount: merges.length,
      removedObjects: removed,
      warnings: result.warnings,
    };
  });

  app.post("/ir/check", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    if (!body.ir || typeof body.ir !== "object") {
      reply.code(400);
      return { ok: false, error: "缺少 ir" };
    }
    const repaired = checkAndRepairIr(body.ir as OntologyIr);
    const normalized = normalizeIr(repaired.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors, issues: repaired.issues };
    }
    return {
      ok: true,
      ir: normalized.ir,
      changed: repaired.changed,
      issues: repaired.issues,
      summary: summarizeIssues(repaired.issues),
    };
  });
  app.post("/introspect/test", async (request, reply) => {
    const normalized = normalizeIntrospectTarget(request.body);
    if (!normalized.ok) {
      reply.code(400);
      return { ok: false, errors: normalized.errors };
    }
    const result = await testIntrospectConnection(normalized.target);
    if (!result.ok) {
      reply.code(400);
      return { ok: false, errors: [result.error] };
    }
    return {
      ok: true,
      serverVersion: result.serverVersion,
      tables: result.tables,
    };
  });

  app.post("/introspect/tables", async (request, reply) => {
    const normalized = normalizeIntrospectTarget(request.body);
    if (!normalized.ok) {
      reply.code(400);
      return { ok: false, errors: normalized.errors };
    }
    const listed = await listIntrospectTables(normalized.target);
    if (!listed.ok) {
      reply.code(400);
      return { ok: false, errors: [listed.error] };
    }
    return { ok: true, serverVersion: listed.serverVersion, tables: listed.tables };
  });

  app.post("/introspect", async (request, reply) => {
    const body = (request.body ?? {}) as Record<string, unknown>;
    const normalized = normalizeIntrospectTarget(body);
    if (!normalized.ok) {
      reply.code(400);
      return { ok: false, errors: normalized.errors };
    }

    const introspected = await introspectSchema(normalized.target);
    if (!introspected.ok) {
      reply.code(400);
      return { ok: false, errors: [introspected.error] };
    }
    if (introspected.result.schema.tables.length === 0) {
      reply.code(400);
      return {
        ok: false,
        errors: ["连接成功，但没有读到任何表；请确认库名/schema 是否正确"],
      };
    }

    try {
      const analysis = await analyzeSchemaSource(introspected.result.schema, {
        fallbackName:
          readNetworkName(body.networkName) ||
          `${normalized.target.database} 知识网络`,
      });
      return {
        ok: true,
        mode: analysis.mode,
        llmError: analysis.llmError,
        ir: analysis.ir,
        warnings: analysis.warnings,
        schema: analysis.schemaStats,
        openQuestions: analysis.openQuestions,
        binding: analysis.binding,
        bindingDetails: analysis.bindingDetails,
        evidence: analysis.evidence,
        summary: analysis.summary,
        scannedTables: introspected.result.scannedTables,
        serverVersion: introspected.result.serverVersion,
        sampling: introspected.result.sampling,
        masking: analysis.masking,
      };
    } catch (error) {
      reply.code(422);
      return {
        ok: false,
        errors: [error instanceof Error ? error.message : String(error)],
      };
    }
  });
  // ---- 流式直连内省（NDJSON：校验 → 连接 → 读结构 → 抽样 → 生成 → 绑定） ----
  app.post("/introspect/stream", async (request, reply) => {
    reply.raw.writeHead(200, {
      "content-type": "application/x-ndjson; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    });
    const send = (event: Record<string, unknown>) => {
      if (!reply.raw.writableEnded && !reply.raw.destroyed) {
        reply.raw.write(JSON.stringify(event) + "\n");
      }
    };
    const step = (
      id: string,
      status: "running" | "done",
      label: string,
      extra: Record<string, unknown> = {},
    ) => {
      send({ type: "step", id, status, label, ...extra });
    };
    const fail = (error: string) => {
      send({ type: "error", errors: [error] });
      reply.raw.end();
    };

    const body = (request.body ?? {}) as Record<string, unknown>;
    const normalized = normalizeIntrospectTarget(body);
    if (!normalized.ok) {
      send({ type: "error", errors: normalized.errors });
      reply.raw.end();
      return;
    }

    try {
      step("target", "done", "校验连接参数", { labelKey: "copilotIntroStepTarget" });

      const connectStarted = Date.now();
      step("connect", "running", "连接数据库", { labelKey: "copilotIntroStepConnect" });
      const tested = await testIntrospectConnection(normalized.target);
      if (!tested.ok) {
        step("connect", "done", "连接失败", { error: tested.error, labelKey: "copilotIntroStepConnectFail" });
        fail(tested.error);
        return;
      }
      step("connect", "done", `连接成功：${tested.serverVersion}`, {
        detail: `${tested.tables} 张表`,
        ms: Date.now() - connectStarted,
        labelKey: "copilotIntroStepConnectOk",
        labelParams: { version: tested.serverVersion, tables: tested.tables },
      });

      const schemaStarted = Date.now();
      step("schema", "running", "读取表结构", { labelKey: "copilotIntroStepSchema" });
      const listed = await listIntrospectTables({ ...normalized.target, skipSamples: true });
      if (!listed.ok) {
        step("schema", "done", "读取表结构失败", { error: listed.error, labelKey: "copilotIntroStepSchemaFail" });
        fail(listed.error);
        return;
      }
      step("schema", "done", `读取到 ${listed.tables.length} 张表`, {
        ms: Date.now() - schemaStarted,
        labelKey: "copilotIntroStepSchemaOk",
        labelParams: { tables: listed.tables.length },
      });

      const sampleStarted = Date.now();
      step("sample", "running", "读取字段并抽样", { labelKey: "copilotIntroStepSample" });
      const introspected = await introspectSchema(normalized.target);
      if (!introspected.ok) {
        step("sample", "done", "读取结构失败", { error: introspected.error, labelKey: "copilotIntroStepSampleFail" });
        fail(introspected.error);
        return;
      }
      if (introspected.result.schema.tables.length === 0) {
        step("sample", "done", "没有读到任何表", { labelKey: "copilotIntroStepEmpty" });
        fail("连接成功，但没有读到任何表；请确认库名/schema 是否正确");
        return;
      }
      const sampling = introspected.result.sampling;
      step(
        "sample",
        "done",
        sampling ? `抽样 ${sampling.rows} 行（${sampling.mode}）` : "读取结构完成",
        {
          ms: Date.now() - sampleStarted,
          ...(sampling
            ? {
                labelKey: "copilotIntroStepSampleOk",
                labelParams: { rows: sampling.rows, mode: sampling.mode },
              }
            : {}),
        },
      );

      const generateStarted = Date.now();
      step("generate", "running", "调用大模型生成对象与关系", { labelKey: "copilotIntroStepGenerate" });
      const analysis = await analyzeSchemaSource(introspected.result.schema, {
        fallbackName:
          readNetworkName(body.networkName) ||
          `${normalized.target.database ?? normalized.target.schema ?? "数据库"} 知识网络`,
      });
      step(
        "generate",
        "done",
        `生成 ${analysis.ir.objectTypes.length} 个对象类 / ${analysis.ir.relations.length} 条关系`,
        {
          detail: analysis.mode === "llm" ? "大模型" : "规则兜底",
          ms: Date.now() - generateStarted,
          labelKey: "copilotIntroStepGenerateOk",
          labelParams: {
            objects: analysis.ir.objectTypes.length,
            relations: analysis.ir.relations.length,
          },
        },
      );
      step("bind", "done", "推断数据绑定与证据", { labelKey: "copilotIntroStepBind" });

      send({
        type: "result",
        ok: true,
        mode: analysis.mode,
        llmError: analysis.llmError,
        ir: analysis.ir,
        warnings: analysis.warnings,
        schema: analysis.schemaStats,
        openQuestions: analysis.openQuestions,
        binding: analysis.binding,
        bindingDetails: analysis.bindingDetails,
        evidence: analysis.evidence,
        summary: analysis.summary,
        masking: analysis.masking,
        scannedTables: introspected.result.scannedTables,
        serverVersion: introspected.result.serverVersion,
        sampling: introspected.result.sampling,
      });
      reply.raw.end();
    } catch (error) {
      fail(error instanceof Error ? error.message : String(error));
    }
  });

  app.post("/introspect/views", async (request, reply) => {
    const body = (request.body ?? {}) as Record<string, unknown>;
    const normalized = normalizeIntrospectTarget(body);
    if (!normalized.ok) {
      reply.code(400);
      return { ok: false, errors: normalized.errors };
    }
    const rawViews = Array.isArray(body.views) ? body.views : [];
    const views = rawViews
      .map((item) => {
        const view = (item ?? {}) as Record<string, unknown>;
        const columns = Array.isArray(view.columns) ? view.columns : [];
        return {
          viewName:
            typeof view.viewName === "string" ? view.viewName.trim() : "",
          tableName:
            typeof view.tableName === "string" ? view.tableName.trim() : "",
          columns: columns
            .map((column) => {
              const pair = (column ?? {}) as Record<string, unknown>;
              const name =
                typeof pair.column === "string" ? pair.column.trim() : "";
              // 没有来源列的属性（如模型补的 id）用 NULL 占位，保证视图列与属性一一对应。
              return {
                ...(name ? { column: name } : {}),
                property:
                  typeof pair.property === "string" ? pair.property.trim() : "",
              };
            })
            .filter((column) => Boolean(column.property)),
        };
      })
      .filter(
        (view) => view.viewName && view.tableName && view.columns.length > 0,
      );
    if (views.length === 0) {
      reply.code(400);
      return {
        ok: false,
        errors: ["没有可创建的对齐视图（需要对象名/表名/列映射）"],
      };
    }
    try {
      const result = await createAlignmentViews(normalized.target, views);
      return { ok: true, created: result.created, failed: result.failed };
    } catch (error) {
      reply.code(422);
      return {
        ok: false,
        errors: [error instanceof Error ? error.message : String(error)],
      };
    }
  });

  app.post("/compile/preview", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const files = compileIrToBkn(stripGeneratedActionTypes(normalized.ir));
    return {
      ok: true,
      networkId: normalized.ir.networkId,
      warnings: normalized.warnings,
      files,
    };
  });

  app.post("/compile/kn-payload", async (request, reply) => {
    const body = (request.body ?? {}) as {
      ir?: unknown;
      resourceBindings?: Record<string, { id: string; name?: string }>;
    };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    return {
      ok: true,
      networkId: normalized.ir.networkId,
      warnings: normalized.warnings,
      payload: compileIrToKnPayload(stripGeneratedActionTypes(normalized.ir), {
        resourceBindings: body.resourceBindings,
        includeExtraTypes: process.env.COPILOT_KN_INCLUDE_EXTRA_TYPES !== "0",
      }),
    };
  });
  app.post("/compile/attach-plan", async (request, reply) => {
    const body = (request.body ?? {}) as {
      ir?: unknown;
      target?: Partial<AttachTarget>;
      catalogName?: string;
    };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const target = body.target;
    if (
      !target ||
      (target.dialect !== "mysql" && target.dialect !== "postgres") ||
      !target.host ||
      !target.database ||
      !target.user ||
      !target.password
    ) {
      reply.code(400);
      return {
        ok: false,
        errors: [
          "需要提供 target：dialect(mysql|postgres)、host、database、user、password",
        ],
      };
    }
    const plan = buildAttachPlan(normalized.ir, target as AttachTarget, {
      catalogName: body.catalogName,
      networkName: normalized.ir.networkName,
    });
    return { ok: true, networkId: normalized.ir.networkId, plan };
  });
  app.post("/compile/index-plan", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const plan = buildIndexPlan(normalized.ir);
    return { ok: true, networkId: normalized.ir.networkId, plan };
  });
  app.post("/compile/binding-kit", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown; dialect?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }
    const kit = buildBindingKit(normalized.ir, {
      dialect: readDialect(body.dialect),
    });
    return {
      ok: true,
      warnings: [...normalized.warnings, ...kit.warnings],
      files: kit.files,
      stats: kit.stats,
    };
  });

  app.post("/compile/binding-kit/download", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown; dialect?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }

    const kit = buildBindingKit(normalized.ir, {
      dialect: readDialect(body.dialect),
    });
    const folderName = `${normalized.ir.networkId}-binding-kit`;
    const zipped = zipSync(
      Object.fromEntries(
        kit.files.map((file) => [
          `${folderName}/${file.name}`,
          textEncoder.encode(file.content),
        ]),
      ),
    );

    reply
      .header("Content-Type", "application/zip")
      .header(
        "Content-Disposition",
        `attachment; filename="${folderName}.zip"`,
      );
    return reply.send(Buffer.from(zipped));
  });

  app.post("/compile/download", async (request, reply) => {
    const body = (request.body ?? {}) as { ir?: unknown };
    const normalized = normalizeIr(body.ir);
    if (!normalized.ok) {
      reply.code(422);
      return { ok: false, errors: normalized.errors };
    }

    const files = compileIrToBkn(stripGeneratedActionTypes(normalized.ir));
    const folderName = normalized.ir.networkId;
    const zipped = zipSync(
      Object.fromEntries(
        Object.entries(toFilesObject(files)).map(([path, content]) => [
          `${folderName}/${path}`,
          content,
        ]),
      ),
    );

    reply
      .header("Content-Type", "application/zip")
      .header(
        "Content-Disposition",
        `attachment; filename="${folderName}.zip"`,
      );
    return reply.send(Buffer.from(zipped));
  });

  // ---- 线上网络结构（AI 编辑：预览 → 执行 → 回滚） ----
  /**
   * AI 编辑使用的模型：优先使用「模型连接」里选定的平台模型；
   * 未选定则自动回退到平台「模型管理 → 模型配置」里的默认模型，
   * 保证只要平台配置过模型就能直接使用。
   */
  async function resolveNetworkEditModel(
    token: string,
  ): Promise<{ modelId: string; modelName: string }> {
    const settings = readModelSettings();
    if (settings?.mode === "platform" && settings.platformModel) {
      return {
        modelId: settings.platformModel,
        modelName: (
          settings.platformModelName ?? settings.platformModel
        ).trim(),
      };
    }
    const models = await listPlatformModels(token);
    const fallback = models.find((model) => model.isDefault) ?? models[0];
    if (!fallback) {
      throw new Error(
        "平台还没有可用的大模型，请先在「模型管理 → 模型配置」中添加模型",
      );
    }
    return { modelId: fallback.id, modelName: fallback.name };
  }

  app.post("/network/:networkId/plan/stream", async (request, reply) => {
    reply.raw.writeHead(200, {
      "content-type": "application/x-ndjson; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    });
    const send = (event: Record<string, unknown>) => {
      if (!reply.raw.writableEnded && !reply.raw.destroyed) {
        reply.raw.write(JSON.stringify(event) + "\n");
      }
    };
    try {
      const token = readToken(
        request as unknown as { headers: Record<string, unknown> },
      );
      if (!token) {
        send({
          type: "result",
          ok: false,
          error: "需要登录平台后才能使用 AI 编辑",
        });
        reply.raw.end();
        return;
      }
      const { networkId } = request.params as { networkId: string };
      const body = (request.body ?? {}) as { message?: string };
      const message = String(body.message ?? "").trim();
      if (!message) {
        send({ type: "result", ok: false, error: "请描述要修改的内容" });
        reply.raw.end();
        return;
      }
      let editModel: { modelId: string; modelName: string };
      try {
        editModel = await resolveNetworkEditModel(token);
      } catch (modelError) {
        send({
          type: "result",
          ok: false,
          error:
            modelError instanceof Error
              ? modelError.message
              : "平台模型不可用，请检查「模型管理 → 模型配置」",
        });
        reply.raw.end();
        return;
      }
      const plan = await planNetworkEdit(
        token,
        editModel.modelName,
        editModel.modelId,
        networkId,
        message,
        (event) => {
          send({
            type: "step",
            id: event.stage,
            status: event.status,
            label:
              event.stage === "schema"
                ? "读取网络结构"
                : event.stage === "model"
                  ? "模型生成变更计划"
                  : "执行变更",
            detail: event.detail,
            error: event.error,
          });
        },
      );
      send({ type: "result", ok: true, plan, model: editModel.modelName });
      reply.raw.end();
    } catch (error) {
      send({
        type: "result",
        ok: false,
        error: error instanceof Error ? error.message : "生成变更计划失败",
      });
      if (!reply.raw.writableEnded) reply.raw.end();
    }
  });

  app.post("/network/:networkId/apply/stream", async (request, reply) => {
    reply.raw.writeHead(200, {
      "content-type": "application/x-ndjson; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      "x-accel-buffering": "no",
    });
    const send = (event: Record<string, unknown>) => {
      if (!reply.raw.writableEnded && !reply.raw.destroyed) {
        reply.raw.write(JSON.stringify(event) + "\n");
      }
    };
    try {
      const token = readToken(
        request as unknown as { headers: Record<string, unknown> },
      );
      if (!token) {
        send({
          type: "result",
          ok: false,
          error: "需要登录平台后才能执行变更",
        });
        reply.raw.end();
        return;
      }
      const { networkId } = request.params as { networkId: string };
      const body = (request.body ?? {}) as { ops?: NetworkEditOp[] };
      const ops = Array.isArray(body.ops) ? body.ops : [];
      if (ops.length === 0) {
        send({ type: "result", ok: false, error: "没有可执行的变更" });
        reply.raw.end();
        return;
      }
      const result = await applyNetworkEdit(token, networkId, ops, (event) => {
        send({
          type: "step",
          id: `op-${event.index}`,
          status: "running",
          label: `应用第 ${event.index}/${event.total} 项变更`,
          labelKey: "copilotStepApplyOp",
          labelParams: { index: event.index, total: event.total },
          index: event.index,
          total: event.total,
        });
      });
      send({ type: "result", ok: true, result });
      reply.raw.end();
    } catch (error) {
      send({
        type: "result",
        ok: false,
        error: error instanceof Error ? error.message : "执行变更失败",
      });
      if (!reply.raw.writableEnded) reply.raw.end();
    }
  });

  app.get("/network/:networkId/schema", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token) {
      reply.code(401);
      return { ok: false, error: "需要登录平台后才能查看网络结构" };
    }
    const { networkId } = request.params as { networkId: string };
    try {
      const schema = await buildNetworkSchemaBrief(token, networkId);
      return { ok: true, schema };
    } catch (error) {
      reply.code(502);
      return {
        ok: false,
        error: error instanceof Error ? error.message : "读取网络结构失败",
      };
    }
  });

  app.post("/network/:networkId/plan", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token) {
      reply.code(401);
      return { ok: false, error: "需要登录平台后才能使用 AI 编辑" };
    }
    const { networkId } = request.params as { networkId: string };
    const body = (request.body ?? {}) as { message?: string };
    const message = String(body.message ?? "").trim();
    if (!message) {
      reply.code(400);
      return { ok: false, error: "请描述要修改的内容" };
    }
    let editModel: { modelId: string; modelName: string };
    try {
      editModel = await resolveNetworkEditModel(token);
    } catch (modelError) {
      reply.code(400);
      return {
        ok: false,
        error:
          modelError instanceof Error
            ? modelError.message
            : "平台模型不可用，请检查「模型管理 → 模型配置」",
      };
    }
    try {
      const plan = await planNetworkEdit(
        token,
        editModel.modelName,
        editModel.modelId,
        networkId,
        message,
      );
      return { ok: true, plan, model: editModel.modelName };
    } catch (error) {
      reply.code(502);
      return {
        ok: false,
        error: error instanceof Error ? error.message : "生成变更计划失败",
      };
    }
  });

  app.post("/network/:networkId/apply", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token) {
      reply.code(401);
      return { ok: false, error: "需要登录平台后才能执行变更" };
    }
    const { networkId } = request.params as { networkId: string };
    const body = (request.body ?? {}) as { ops?: NetworkEditOp[] };
    const ops = Array.isArray(body.ops) ? body.ops : [];
    if (ops.length === 0) {
      reply.code(400);
      return { ok: false, error: "没有可执行的变更" };
    }
    try {
      const result = await applyNetworkEdit(token, networkId, ops);
      return { ok: true, result };
    } catch (error) {
      reply.code(502);
      return {
        ok: false,
        error: error instanceof Error ? error.message : "执行变更失败",
      };
    }
  });

  app.post("/network/:networkId/rollback", async (request, reply) => {
    const token = readToken(
      request as unknown as { headers: Record<string, unknown> },
    );
    if (!token) {
      reply.code(401);
      return { ok: false, error: "需要登录平台后才能回滚" };
    }
    const { networkId } = request.params as { networkId: string };
    const body = (request.body ?? {}) as { snapshotId?: string };
    const snapshotId = String(body.snapshotId ?? "").trim();
    if (!snapshotId) {
      reply.code(400);
      return { ok: false, error: "缺少 snapshotId" };
    }
    try {
      const result = await rollbackNetworkEdit(token, networkId, snapshotId);
      return { ok: true, result };
    } catch (error) {
      reply.code(502);
      return {
        ok: false,
        error: error instanceof Error ? error.message : "回滚失败",
      };
    }
  });
}
