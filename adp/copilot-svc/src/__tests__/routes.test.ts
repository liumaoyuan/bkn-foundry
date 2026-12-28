import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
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
    expect(body.ir.actionTypes).toEqual([]);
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

  it("chat forwards structured confirmation choices in the done event", async () => {
    const modelServer = createServer((_request, response) => {
      const content =
        '好的，有一项需要确认，请在下方选择。\n@@CHANGES@@\n' +
        JSON.stringify({
          ops: [],
          clarifications: [
            {
              question: "物流源按哪种粒度建模？",
              options: [
                { label: "承运商主体", recommended: true },
                { label: "具体发货渠道或线路" },
              ],
            },
          ],
        });
      response.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8" });
      response.write(
        `data: ${JSON.stringify({ choices: [{ delta: { content } }] })}\n\n`,
      );
      response.write("data: [DONE]\n\n");
      response.end();
    });
    await new Promise<void>((resolve) => modelServer.listen(0, "127.0.0.1", () => resolve()));
    const address = modelServer.address();
    const port = typeof address === "object" && address ? address.port : 0;
    process.env.COPILOT_LLM_BASE_URL = `http://127.0.0.1:${port}/v1`;
    process.env.COPILOT_LLM_API_KEY = "sk-test-key";
    process.env.COPILOT_LLM_MODEL = "test-model";

    try {
      const app = buildApp();
      const res = await app.inject({
        method: "POST",
        url: "/api/copilot/chat",
        payload: { sessionId: "test", messages: [{ role: "user", content: "新增物流源" }] },
      });
      const doneLine = res.body
        .split("\n\n")
        .find((line) => line.includes('"type":"done"'));
      expect(doneLine).toBeTruthy();
      const done = JSON.parse((doneLine ?? "").replace(/^data:\s*/, "")) as {
        clarifications?: Array<{ question: string; options: Array<{ label: string }> }>;
      };
      expect(done.clarifications).toEqual([
        {
          question: "物流源按哪种粒度建模？",
          options: [
            { label: "承运商主体", recommended: true },
            { label: "具体发货渠道或线路" },
          ],
        },
      ]);
    } finally {
      delete process.env.COPILOT_LLM_BASE_URL;
      delete process.env.COPILOT_LLM_API_KEY;
      delete process.env.COPILOT_LLM_MODEL;
      await new Promise<void>((resolve) => modelServer.close(() => resolve()));
    }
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
      expect(result.ir.actionTypes).toEqual([]);
    } finally {
      delete process.env.COPILOT_LLM_BASE_URL;
      delete process.env.COPILOT_LLM_MODEL;
      delete process.env.COPILOT_LLM_API_KEY;
    }
  });

  it("analyze/stream accepts samples from more than ten dataset tables", async () => {
    const boundary = "----copilot-batch-boundary";
    const parts: string[] = [
      `--${boundary}`,
      'Content-Disposition: form-data; name="text"',
      "",
      "根据以下数据表推断本体。",
    ];
    for (let index = 1; index <= 17; index += 1) {
      parts.push(
        `--${boundary}`,
        `Content-Disposition: form-data; name="dataFiles"; filename="table-${index}.csv"`,
        "Content-Type: text/csv",
        "",
        "id,name,category",
        `${index},对象${index},分类${index}`,
      );
    }
    parts.push(`--${boundary}--`, "");
    const app = buildApp();
    try {
      const res = await app.inject({
        method: "POST",
        url: "/api/copilot/analyze/stream",
        headers: {
          "content-type": `multipart/form-data; boundary=${boundary}`,
        },
        payload: Buffer.from(parts.join("\r\n"), "utf8"),
      });

      expect(res.statusCode).toBe(200);
      const resultLine = res.body
        .split("\n")
        .filter((line) => line.includes('"type":"result"'))
        .pop();
      expect(resultLine).toBeTruthy();
      const result = JSON.parse(resultLine ?? "{}");
      expect(result.ok).toBe(true);
      expect(result.files).toHaveLength(17);
      expect(result.errors).toBeUndefined();
    } finally {
      await app.close();
    }
  });

  it("compile/kn-payload never imports generated action types", async () => {
    const app = buildApp();
    const res = await app.inject({
      method: "POST",
      url: "/api/copilot/compile/kn-payload",
      payload: {
        ir: {
          networkId: "kn_no_actions",
          networkName: "不自动创建行动",
          objectTypes: [
            {
              id: "exception",
              name: "履约异常",
              properties: [{ name: "id", displayName: "编号", type: "string" }],
            },
          ],
          relations: [],
          actionTypes: [
            {
              id: "handle_exception",
              name: "处理履约异常",
              actionType: "modify",
              boundObject: "exception",
            },
          ],
        },
      },
    });

    expect(res.statusCode).toBe(200);
    const body = res.json() as {
      payload: { action_types?: unknown[]; object_types: unknown[] };
    };
    expect(body.payload.object_types).toHaveLength(1);
    expect(body.payload.action_types).toEqual([]);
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

});
