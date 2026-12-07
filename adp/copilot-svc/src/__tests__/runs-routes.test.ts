import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { buildApp } from "../server.js";

// ASCII-only fixture: encoding-safe and enough for the heuristic extractor.
const sampleText = ["# Fleet", "", "## Ship", "## Port", "", "Ship docks at port."].join("\n");

let tempRoot = "";

beforeAll(() => {
  tempRoot = mkdtempSync(join(tmpdir(), "copilot-runs-routes-"));
  process.env.COPILOT_SETTINGS_PATH = join(tempRoot, "model-config.json");
  process.env.COPILOT_RUNS_DIR = join(tempRoot, "runs");
  delete process.env.COPILOT_LLM_BASE_URL;
  delete process.env.COPILOT_LLM_API_KEY;
  delete process.env.COPILOT_LLM_MODEL;
});

afterAll(() => {
  delete process.env.COPILOT_SETTINGS_PATH;
  delete process.env.COPILOT_RUNS_DIR;
  rmSync(tempRoot, { recursive: true, force: true });
});

describe("run trace routes", () => {
  it("analyze returns a runId that the runs endpoints expose", async () => {
    const app = buildApp();
    const analysis = await app.inject({
      method: "POST",
      url: "/api/copilot/analyze",
      payload: { text: sampleText, networkName: "Fleet network" },
    });
    expect(analysis.statusCode).toBe(200);
    const body = analysis.json();
    expect(body.ok).toBe(true);
    expect(typeof body.runId).toBe("string");

    const list = await app.inject({ method: "GET", url: "/api/copilot/runs" });
    expect(list.statusCode).toBe(200);
    const runs = list.json().runs as Array<{ runId: string; objects: number }>;
    expect(runs.some((run) => run.runId === body.runId)).toBe(true);
    expect(runs[0].objects).toBeGreaterThan(0);

    const detail = await app.inject({ method: "GET", url: `/api/copilot/runs/${body.runId}` });
    expect(detail.statusCode).toBe(200);
    expect(detail.json().trace.runId).toBe(body.runId);

    const manifest = await app.inject({
      method: "GET",
      url: `/api/copilot/runs/${body.runId}/manifest`,
    });
    expect(manifest.statusCode).toBe(200);
    expect(String(manifest.headers["content-disposition"])).toContain("manifest.json");
    expect(manifest.json().format).toBe("bkn-manifest@1");
  });

  it("returns 404 for unknown runs and rejects traversal", async () => {
    const app = buildApp();
    const missing = await app.inject({ method: "GET", url: "/api/copilot/runs/run_19990101_000000" });
    expect(missing.statusCode).toBe(404);

    const traversal = await app.inject({
      method: "GET",
      url: "/api/copilot/runs/..%2F..%2Fmodel-config",
    });
    expect(traversal.statusCode).toBe(404);
  });
});
