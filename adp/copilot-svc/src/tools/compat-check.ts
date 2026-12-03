/**
 * 兼容性自检：用当前配置的模型跑一组代表性任务，输出耗时、JSON 合法率、
 * 操作（ops）遵从率与失败原因。用于内网 Qwen 等 OpenAI 兼容实现上线前验证。
 *
 * 用法：
 *   node node_modules/tsx/dist/cli.mjs src/tools/compat-check.ts
 */
import { existsSync } from "node:fs";

import {
  chatWithDraft,
  chatWithDraftStream,
  extractIrWithLlm,
  isLlmConfigured,
  readLlmConfig,
} from "../llm.js";
import type { OntologyIr } from "../types/ir.js";

// 直接运行脚本时把同目录的 .env 读进进程环境（与 server.ts 行为一致）。
if (existsSync(".env") && typeof process.loadEnvFile === "function") {
  process.loadEnvFile(".env");
}

type ScenarioResult = {
  name: string;
  ok: boolean;
  durationMs: number;
  objects?: number;
  relations?: number;
  ops?: number;
  replyLength?: number;
  error?: string;
};

const DESIGN_TEXT = `设备运维本体设计方案
一、设备：设备编号、设备名称、设备类别、安装位置、运行状态、投运日期。
二、部件：设备由多个部件组成，部件编号、部件名称、所属设备。
三、故障：部件发生故障时记录故障编号、故障现象、严重程度、发生时间。
四、维修工单：故障生成维修工单，包含工单编号、故障编号、处理人、状态、创建时间。`;

const BASE_IR: OntologyIr = {
  networkId: "compat_check",
  networkName: "兼容性自检",
  objectTypes: [
    {
      id: "device",
      name: "设备",
      properties: [
        { name: "device_code", displayName: "设备编号", type: "string" },
        { name: "device_name", displayName: "设备名称", type: "string" },
      ],
      primaryKey: "device_code",
    },
  ],
  relations: [],
};

async function runAnalyze(): Promise<ScenarioResult> {
  const startedAt = Date.now();
  const result = await extractIrWithLlm(DESIGN_TEXT);
  const durationMs = Date.now() - startedAt;
  if ("error" in result) {
    return { name: "analyze-json", ok: false, durationMs, error: result.error };
  }
  const raw = result.raw as { objectTypes?: unknown[]; relations?: unknown[] } | null;
  const objects = Array.isArray(raw?.objectTypes) ? raw.objectTypes.length : 0;
  const relations = Array.isArray(raw?.relations) ? raw.relations.length : 0;
  return { name: "analyze-json", ok: objects > 0, durationMs, objects, relations };
}

async function runChat(): Promise<ScenarioResult> {
  const startedAt = Date.now();
  const result = await chatWithDraft(
    [
      { role: "user", content: "再加一个「部件」对象，并建立设备包含部件的关系。" },
    ],
    BASE_IR,
  );
  const durationMs = Date.now() - startedAt;
  if (!result.ok) {
    return { name: "chat-ops", ok: false, durationMs, error: result.error };
  }
  const ops = Array.isArray(result.ops) ? result.ops.length : 0;
  return {
    name: "chat-ops",
    ok: ops > 0,
    durationMs,
    ops,
    replyLength: result.reply?.length ?? 0,
  };
}

async function runChatStream(): Promise<ScenarioResult> {
  const startedAt = Date.now();
  const result = await chatWithDraftStream(
    [
      { role: "user", content: "给设备对象新增一个属性 warranty_period（质保期，字符串类型）。" },
    ],
    BASE_IR,
    () => undefined,
  );
  const durationMs = Date.now() - startedAt;
  if (!result.ok) {
    return { name: "chat-ops-stream", ok: false, durationMs, error: result.error };
  }
  const ops = Array.isArray(result.ops) ? result.ops.length : 0;
  return {
    name: "chat-ops-stream",
    ok: ops > 0,
    durationMs,
    ops,
    replyLength: result.reply?.length ?? 0,
  };
}

function printReport(results: ScenarioResult[]): void {
  const config = readLlmConfig();
  const lines: string[] = [];
  lines.push(`# 模型兼容性自检（${new Date().toISOString()}）`);
  lines.push("");
  lines.push(`- 接口：${config?.baseUrl ?? "(未配置)"}`);
  lines.push(`- 模型：${config?.model ?? "(未配置)"}`);
  lines.push("");
  lines.push("| 场景 | 结果 | 耗时 | 对象 | 关系 | ops | 回复长度 | 失败原因 |");
  lines.push("| --- | --- | --- | --- | --- | --- | --- | --- |");
  for (const item of results) {
    lines.push(
      `| ${item.name} | ${item.ok ? "通过" : "失败"} | ${item.durationMs} ms | ${item.objects ?? "-"} | ${item.relations ?? "-"} | ${item.ops ?? "-"} | ${item.replyLength ?? "-"} | ${item.error ? item.error.slice(0, 120) : "-"} |`,
    );
  }
  const passed = results.filter((item) => item.ok).length;
  lines.push("");
  lines.push(`通过 ${passed}/${results.length}。`);
  console.log(lines.join("\n"));
}

async function main(): Promise<void> {
  if (!isLlmConfigured()) {
    console.error("未配置模型（COPILOT_LLM_BASE_URL / COPILOT_LLM_MODEL / COPILOT_LLM_API_KEY）。");
    process.exitCode = 2;
    return;
  }
  const results: ScenarioResult[] = [];
  for (const runner of [runAnalyze, runChat, runChatStream]) {
    try {
      results.push(await runner());
    } catch (error) {
      results.push({
        name: runner.name,
        ok: false,
        durationMs: 0,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
  printReport(results);
  if (results.some((item) => !item.ok)) {
    process.exitCode = 1;
  }
}

void main();
