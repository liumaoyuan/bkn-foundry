import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { unzipSync } from "fflate";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { buildApp } from "../server.js";

const sampleText = [
  "# 设备运维",
  "",
  "## 设备",
  "## 部件",
  "## 故障",
  "## 工单",
  "",
  "设备包含部件，故障产生工单。",
].join("\n");

let settingsDir = "";

beforeAll(() => {
  // 单测把模型配置写到临时目录，避免读到开发者本机的 data/model-config.json
  settingsDir = mkdtempSync(join(tmpdir(), "copilot-settings-"));
  process.env.COPILOT_SETTINGS_PATH = join(settingsDir, "model-config.json");
  delete process.env.COPILOT_LLM_BASE_URL;
  delete process.env.COPILOT_LLM_API_KEY;
  delete process.env.COPILOT_LLM_MODEL;
});

afterAll(() => {
  delete process.env.COPILOT_SETTINGS_PATH;
  rmSync(settingsDir, { recursive: true, force: true });
});

describe("copilot routes", () => {
  it("health reports heuristic mode and settings source by default", async () => {
    const app = buildApp();
    const res = await app.inject({ method: "GET", url: "/api/copilot/health" });
    expect(res.statusCode).toBe(200);
    expect(res.json()).toMatchObject({ ok: true, mode: "heuristic", settingsSource: "none" });
  });

  it("analyze turns pasted text into an IR", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/analyze",
      payload: { text: sampleText, networkName: "设备运维网络" },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json();
    expect(body.ok).toBe(true);
    expect(body.mode).toBe("heuristic");
    expect(body.ir.networkName).toBe("设备运维网络");
    expect(body.ir.objectTypes.length).toBeGreaterThanOrEqual(4);
    expect(body.ir.objectTypes[0].properties[0].name).toBe("id");
    expect(body.summary.objectTypes).toBe(body.ir.objectTypes.length);
  });

  it("compile/preview returns .bkn files", async () => {
    const app = buildApp();
    const analyze = await app.inject({
      method: "POST",
      url: "/api/copilot/analyze",
      payload: { text: sampleText },
    });
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/compile/preview",
      payload: { ir: analyze.json().ir },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json();
    expect(body.ok).toBe(true);
    const paths = body.files.map((file: { path: string }) => file.path);
    expect(paths).toContain("network.bkn");
    expect(paths.some((path: string) => path.startsWith("object_types/"))).toBe(true);
    const objectFile = body.files.find((file: { path: string }) =>
      file.path.startsWith("object_types/"),
    );
    expect(objectFile.content).toContain("type: object_type");
    expect(objectFile.content).toContain("Primary Keys: id");
  });

  it("compile/download returns a zip containing the package", async () => {
    const app = buildApp();
    const analyze = await app.inject({
      method: "POST",
      url: "/api/copilot/analyze",
      payload: { text: sampleText },
    });
    const ir = analyze.json().ir;

    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/compile/download",
      payload: { ir },
    });

    expect(res.statusCode).toBe(200);
    expect(res.headers["content-type"]).toContain("application/zip");
    const files = unzipSync(new Uint8Array(res.rawPayload));
    const names = Object.keys(files);
    expect(names).toContain(`${ir.networkId}/network.bkn`);
  });

  it("settings round-trip masks the api key and drives llm mode", async () => {
    const app = buildApp();

    const empty = await app.inject({ method: "GET", url: "/api/copilot/settings" });
    expect(empty.json()).toMatchObject({ ok: true, source: "none", apiKeyMasked: "" });

    const invalid = await app.inject({
      method: "PUT",
      url: "/api/copilot/settings",
      payload: { baseUrl: "ftp://example.com", model: "m", apiKey: "sk-test-123456" },
    });
    expect(invalid.statusCode).toBe(400);

    const missingKey = await app.inject({
      method: "PUT",
      url: "/api/copilot/settings",
      payload: { baseUrl: "https://api.deepseek.com/v1", model: "deepseek-chat" },
    });
    expect(missingKey.statusCode).toBe(400);

    const saved = await app.inject({
      method: "PUT",
      url: "/api/copilot/settings",
      payload: { baseUrl: "https://api.deepseek.com/v1", model: "deepseek-chat", apiKey: "sk-test-12345678" },
    });
    expect(saved.statusCode).toBe(200);
    expect(saved.json()).toMatchObject({
      ok: true,
      source: "file",
      model: "deepseek-chat",
      apiKeyMasked: "sk-t***5678",
    });

    // 保存后 key 不再需要重复输入
    const updated = await app.inject({
      method: "PUT",
      url: "/api/copilot/settings",
      payload: { baseUrl: "https://api.deepseek.com/v1", model: "deepseek-reasoner" },
    });
    expect(updated.json()).toMatchObject({ ok: true, model: "deepseek-reasoner" });

    const health = await app.inject({ method: "GET", url: "/api/copilot/health" });
    expect(health.json()).toMatchObject({ mode: "llm", settingsSource: "file" });

    const cleared = await app.inject({ method: "DELETE", url: "/api/copilot/settings" });
    expect(cleared.json()).toMatchObject({ ok: true, source: "none" });
  });

  it("chat streams a fallback reply when no model is configured", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/chat",
      payload: { sessionId: "t", messages: [{ role: "user", content: "给草案加一个备件对象" }] },
    });

    expect(res.statusCode).toBe(200);
    expect(res.headers["content-type"]).toContain("text/event-stream");
    const lines = res.body.split("\n\n").filter(Boolean);
    expect(lines.some((line) => line.includes('"type":"delta"'))).toBe(true);
    expect(lines.at(-1)).toContain('"type":"done"');
    expect(res.body).toContain("模型连接");
  });

  it("analyze/stream tries the env configured model before falling back to rules", async () => {    // Regression: the streaming endpoint used to ignore env-configured models and jump
    // straight to the heuristic extractor, while POST /analyze used the model.
    process.env.COPILOT_LLM_BASE_URL = "http://127.0.0.1:1/v1";
    process.env.COPILOT_LLM_MODEL = "test-model";
    process.env.COPILOT_LLM_API_KEY = "sk-test";
    try {
      const app = buildApp();
      const res = await app.inject({
        method: "POST",
        url: "/api/copilot/analyze/stream",
        payload: { text: sampleText, networkName: "设备运维网络" },
      });

      expect(res.statusCode).toBe(200);
      expect(res.body).toContain('"id":"llm"');
      const resultLine = res.body
        .split("\n")
        .filter((line) => line.includes('"type":"result"'))
        .pop();
      expect(resultLine).toBeTruthy();
      const result = JSON.parse(resultLine ?? "{}");
      expect(result.mode).toBe("heuristic");
      expect(result.llmError).toBeTruthy();
      expect(result.ir.objectTypes.length).toBeGreaterThan(0);
    } finally {
      delete process.env.COPILOT_LLM_BASE_URL;
      delete process.env.COPILOT_LLM_MODEL;
      delete process.env.COPILOT_LLM_API_KEY;
    }
  });

  it("ir/synonyms tolerates an empty draft instead of failing", async () => {
    // Regression: the drawer can call this while the draft is still empty; it should
    // return no groups rather than a 422 "没有解析出任何对象类型".
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/ir/synonyms",
      payload: { ir: { networkId: "empty", networkName: "空草案", objectTypes: [], relations: [] } },
    });

    expect(res.statusCode).toBe(200);
    expect(res.json()).toMatchObject({ ok: true, groups: [] });
  });

  it("ir/merge-material keeps the draft when incoming material has no objects", async () => {
    // Regression: absorbing material that yields nothing must not error out.
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/ir/merge-material",
      payload: {
        base: {
          networkId: "merge_net",
          networkName: "合并测试",
          objectTypes: [
            {
              id: "device",
              name: "设备",
              properties: [{ name: "id", displayName: "ID", type: "string" }],
            },
          ],
          relations: [],
        },
        incoming: { networkId: "incoming", networkName: "空材料", objectTypes: [], relations: [] },
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json() as { ok: boolean; ir: { objectTypes: unknown[] }; summary: { addedObjects: number } };
    expect(body.ok).toBe(true);
    expect(body.ir.objectTypes.length).toBe(1);
    expect(body.summary.addedObjects).toBe(0);
  });

  it("introspect/stream reports validation errors as an ndjson error event", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/introspect/stream",
      payload: { dialect: "mysql", host: "", database: "erp", user: "reader" },
    });

    expect(res.statusCode).toBe(200);
    expect(res.headers["content-type"]).toContain("application/x-ndjson");
    const events = res.body
      .split("\n")
      .filter((line) => line.trim().length > 0)
      .map((line) => JSON.parse(line) as { type: string; errors?: string[] });
    const errorEvent = events.find((event) => event.type === "error");
    expect(errorEvent?.errors?.length).toBeGreaterThan(0);
    expect(errorEvent?.errors?.join("；")).toContain("请填写");
  });

  it("analyze accepts extraction constraints and returns an audit", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/analyze",
      payload: {
        text: "设备包含部件。设备有编号、名称、状态；部件有编号、名称。",
        constraints: { preset: "concise" },
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json() as {
      ok: boolean;
      constraints: { preset: string; targetObjects: { min: number; max: number } };
      audit: { verdict: string; metrics: { objects: number } };
    };
    expect(body.ok).toBe(true);
    expect(body.constraints.preset).toBe("concise");
    expect(body.constraints.targetObjects).toEqual({ min: 4, max: 6 });
    expect(body.audit.metrics.objects).toBeGreaterThan(0);
  });

  it("ir/audit reports the verdict for an existing draft", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/ir/audit",
      payload: {
        ir: {
          networkId: "kn_audit",
          networkName: "审计",
          objectTypes: [
            { id: "device", name: "设备", properties: Array.from({ length: 6 }, (_, i) => ({ name: `p${i}`, type: "string" })) },
            { id: "fault", name: "故障", properties: Array.from({ length: 6 }, (_, i) => ({ name: `q${i}`, type: "string" })) },
            { id: "order", name: "工单", properties: Array.from({ length: 6 }, (_, i) => ({ name: `r${i}`, type: "string" })) },
            { id: "part", name: "部件", properties: Array.from({ length: 6 }, (_, i) => ({ name: `s${i}`, type: "string" })) },
          ],
          relations: [
            { id: "r1", name: "包含部件", source: "device", target: "part" },
            { id: "r2", name: "发生故障", source: "part", target: "fault" },
            { id: "r3", name: "生成工单", source: "fault", target: "order" },
          ],
        },
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json() as { ok: boolean; audit: { verdict: string; metrics: { objects: number } } };
    expect(body.ok).toBe(true);
    expect(body.audit.metrics.objects).toBe(4);
    expect(["fine", "too-fine", "too-coarse"]).toContain(body.audit.verdict);
  });

  it("ir/refine demotes same-table objects into properties", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/ir/refine",
      payload: {
        constraints: { preset: "concise" },
        ir: {
          networkId: "kn_refine",
          networkName: "精炼",
          objectTypes: [
            {
              id: "device",
              name: "设备",
              sourceTable: "t_device",
              properties: [
                { name: "code", type: "string" },
                { name: "name", type: "string" },
                { name: "status", type: "string" },
              ],
            },
            {
              id: "education",
              name: "学历",
              sourceTable: "t_device",
              properties: [{ name: "education", type: "string" }],
            },
          ],
          relations: [{ id: "r1", name: "拥有学历", source: "device", target: "education" }],
        },
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json() as {
      ok: boolean;
      ir: { objectTypes: Array<{ name: string; properties: Array<{ displayName?: string }> }> };
      summary: { demotedObjects: Array<{ name: string; host: string }> };
      audit: { verdict: string };
    };
    expect(body.ok).toBe(true);
    expect(body.ir.objectTypes).toHaveLength(1);
    expect(body.summary.demotedObjects.map((item) => item.name)).toContain("学历");
    expect(body.ir.objectTypes[0].properties.some((property) => property.displayName === "学历")).toBe(true);
    expect(body.audit.verdict).toBeDefined();
  });
});
