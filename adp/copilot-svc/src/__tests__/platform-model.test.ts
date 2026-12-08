import { afterEach, describe, expect, it, vi } from "vitest";

import { extractIrWithPlatform, testPlatformConnection } from "../llm.js";

function mockPlatformResponse(content: string) {
  const fetchMock = vi.fn().mockResolvedValue(
    new Response(
      JSON.stringify({
        choices: [{ message: { content } }],
      }),
      {
        status: 200,
        headers: { "content-type": "application/json" },
      },
    ),
  );
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("platform model identity", () => {
  it("sends both the model name and model ID when testing a connection", async () => {
    const fetchMock = mockPlatformResponse("ok");

    await expect(
      testPlatformConnection("token", "deepseek", "2126950850680197120"),
    ).resolves.toMatchObject({ ok: true });

    const body = JSON.parse(
      String((fetchMock.mock.calls[0]?.[1] as RequestInit | undefined)?.body),
    ) as Record<string, unknown>;
    expect(body).toMatchObject({
      model: "deepseek",
      model_id: "2126950850680197120",
    });
  });

  it("keeps the model ID when extracting an ontology draft", async () => {
    const fetchMock = mockPlatformResponse('{"networkName":"demo"}');

    await extractIrWithPlatform(
      "token",
      "deepseek",
      "2126950850680197120",
      "设备台账",
    );

    const body = JSON.parse(
      String((fetchMock.mock.calls[0]?.[1] as RequestInit | undefined)?.body),
    ) as Record<string, unknown>;
    expect(body).toMatchObject({
      model: "deepseek",
      model_id: "2126950850680197120",
    });
  });
});
