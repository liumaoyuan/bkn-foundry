/**
 * 模型接口契约测试：不连真实模型，用本地假服务模拟「弱模型」的坏输出，
 * 验证容错解析、重试一次与兼容模式的行为。
 */
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { chatWithDraft, chatWithDraftStream, extractIrWithLlm } from "../llm.js";

type ChatMessage = { role: string; content: string };
type Reply = { content: string };
type Recorded = { body: { messages?: ChatMessage[]; stream?: boolean } };

let server: Server;
let baseUrl = "";
let requests: Recorded[] = [];
let replyFor: (messages: ChatMessage[]) => Reply = () => ({ content: "{}" });

function lastUserText(messages: ChatMessage[]): string {
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    if (messages[index].role === "user") {
      return messages[index].content;
    }
  }
  return "";
}

async function handleRequest(
  request: import("node:http").IncomingMessage,
  response: import("node:http").ServerResponse,
): Promise<void> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(Buffer.from(chunk as Buffer));
  }
  const raw = Buffer.concat(chunks).toString("utf8");
  const body = raw ? (JSON.parse(raw) as Recorded["body"]) : {};
  requests.push({ body });
  const messages = body.messages ?? [];
  void lastUserText(messages);
  const { content } = replyFor(messages);

  if (body.stream) {
    response.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8" });
    for (let index = 0; index < content.length; index += 6) {
      const delta = content.slice(index, index + 6);
      response.write(`data: ${JSON.stringify({ choices: [{ delta: { content: delta } }] })}\n\n`);
    }
    response.write("data: [DONE]\n\n");
    response.end();
    return;
  }

  response.writeHead(200, { "Content-Type": "application/json" });
  response.end(JSON.stringify({ choices: [{ message: { content } }] }));
}

beforeAll(async () => {
  server = createServer((request, response) => {
    void handleRequest(request, response);
  });
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address() as AddressInfo;
  baseUrl = `http://127.0.0.1:${address.port}/v1`;
});

afterAll(async () => {
  delete process.env.COPILOT_LLM_BASE_URL;
  delete process.env.COPILOT_LLM_API_KEY;
  delete process.env.COPILOT_LLM_MODEL;
  delete process.env.COPILOT_LLM_COMPAT;
  await new Promise<void>((resolve) => {
    server.close(() => resolve());
  });
});

beforeEach(() => {
  requests = [];
  process.env.COPILOT_LLM_BASE_URL = baseUrl;
  process.env.COPILOT_LLM_API_KEY = "sk-test-key";
  process.env.COPILOT_LLM_MODEL = "weak-model";
  delete process.env.COPILOT_PLATFORM_MODEL_ID;
  delete process.env.COPILOT_LLM_COMPAT;
  replyFor = () => ({ content: "{}" });
});

describe("llm contract tolerance", () => {
  it("extracts JSON through fences, full-width punctuation and trailing commas", async () => {
    replyFor = () => ({
      content: '结果如下：\n```json\n{"networkId"："demo_net", "networkName":"演示网络",}\n```\n以上。',
    });

    const result = await extractIrWithLlm("设备台账与部件清单");

    expect(result).toHaveProperty("raw");
    const raw = (result as { raw: { networkId?: string } }).raw;
    expect(raw.networkId).toBe("demo_net");
  });

  it("retries once when the first reply has no ops", async () => {
    let call = 0;
    replyFor = () => {
      call += 1;
      if (call === 1) {
        return { content: "好的，我会新增一个网关对象。" };
      }
      return {
        content:
          '好的，已补充网关。\n@@CHANGES@@\n[{"op":"add_object","object":{"id":"gateway","name":"网关","properties":[]}}]',
      };
    };

    const result = await chatWithDraft(
      [{ role: "user", content: "加一个网关对象" }],
      { networkId: "kn_demo", objectTypes: [], relations: [] },
    );

    expect(result.ok).toBe(true);
    expect(requests).toHaveLength(2);
    if (result.ok) {
      expect(Array.isArray(result.ops) ? result.ops.length : 0).toBe(1);
    }
  });

  it("returns structured decisions without retrying when the reply needs confirmation", async () => {
    replyFor = () => ({
      content:
        '好的，有两项需要你确认，请在下方选择。\n@@CHANGES@@\n' +
        JSON.stringify({
          ops: [],
          clarifications: [
            {
              question: "「物流源」按哪种粒度建模？",
              options: [
                { label: "承运商主体", description: "一个物流源可关联多个运单", recommended: true },
                { label: "具体发货渠道或线路", description: "按线路表达更细粒度" },
              ],
            },
          ],
        }),
    });

    const deltas: string[] = [];
    const result = await chatWithDraftStream(
      [{ role: "user", content: "新增物流源对象并补充关系" }],
      { networkId: "kn_demo", objectTypes: [], relations: [] },
      (text) => deltas.push(text),
    );

    expect(result.ok).toBe(true);
    expect(requests).toHaveLength(1);
    expect(deltas.join("")).not.toContain("@@CHANGES@@");
    if (result.ok) {
      expect(result.clarifications).toEqual([
        {
          question: "「物流源」按哪种粒度建模？",
          options: [
            {
              label: "承运商主体",
              description: "一个物流源可关联多个运单",
              recommended: true,
            },
            { label: "具体发货渠道或线路", description: "按线路表达更细粒度" },
          ],
        },
      ]);
    }
  });

  it("degrades to a plain reply when retry still has no ops", async () => {
    replyFor = () => ({ content: "我需要先确认你的问题：是要新增还是删除？" });

    const result = await chatWithDraft(
      [{ role: "user", content: "改一下" }],
      { networkId: "kn_demo", objectTypes: [], relations: [] },
    );

    expect(result.ok).toBe(true);
    expect(requests).toHaveLength(2);
    if (result.ok) {
      expect(result.reply).toContain("确认");
      expect(result.ops ?? undefined).toBeUndefined();
    }
  });

  it("parses ops from a stream that uses a marker variant", async () => {
    replyFor = () => ({
      content:
        '好的，调整如下：\n@@变更@@\n[{"op":"update_object","objectId":"device","patch":{"name":"设备台账"}}]',
    });

    const deltas: string[] = [];
    const result = await chatWithDraftStream(
      [{ role: "user", content: "把设备改名为设备台账" }],
      { networkId: "kn_demo", objectTypes: [], relations: [] },
      (text) => deltas.push(text),
    );

    expect(result.ok).toBe(true);
    expect(deltas.join("")).toContain("调整如下");
    if (result.ok) {
      expect(Array.isArray(result.ops) ? result.ops.length : 0).toBe(1);
    }
  });

  it("parses ops from an exact stream marker", async () => {
    replyFor = () => ({
      content:
        '补充完成。\n@@CHANGES@@\n[{"op":"add_object","object":{"id":"gateway","name":"网关","properties":[]}}]',
    });

    const result = await chatWithDraftStream(
      [{ role: "user", content: "加网关" }],
      { networkId: "kn_demo", objectTypes: [], relations: [] },
      () => undefined,
    );

    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(Array.isArray(result.ops) ? result.ops.length : 0).toBe(1);
    }
  });

  it("clips long input and adds the strict format note in compat mode", async () => {
    replyFor = () => ({ content: '{"networkId":"x","networkName":"x"}' });
    const longText = "设备".repeat(20_000);

    await extractIrWithLlm(longText);
    const plainRequest = requests[0].body.messages ?? [];
    const plainUser = plainRequest.find((item) => item.role === "user")?.content ?? "";
    expect(plainUser.length).toBe(40_000);

    process.env.COPILOT_LLM_COMPAT = "1";
    requests = [];
    await extractIrWithLlm(longText);
    const compatRequest = requests[0].body.messages ?? [];
    const compatUser = compatRequest.find((item) => item.role === "user")?.content ?? "";
    const compatSystem = compatRequest.find((item) => item.role === "system")?.content ?? "";
    expect(compatUser.length).toBe(30_000);
    expect(compatSystem).toContain("兼容模式");
  });
});
