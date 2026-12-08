import { describe, expect, it } from "vitest";

import {
  findDanglingRelations,
  mergeChunkIrResults,
  pickCandidateSubset,
  runChunkedExtraction,
  selectCandidatesForChunks,
  splitIntoChunks,
  type Candidate,
} from "../chunking.js";

describe("splitIntoChunks", () => {
  it("returns no chunks for empty input", () => {
    const plan = splitIntoChunks("");
    expect(plan.chunks).toHaveLength(0);
    expect(plan.totalChars).toBe(0);
    expect(plan.truncatedChars).toBe(0);
  });

  it("keeps a short document in one chunk", () => {
    const plan = splitIntoChunks("设备包含部件。设备发生故障。", { maxChars: 1000 });
    expect(plan.chunks).toHaveLength(1);
    expect(plan.chunks[0].text).toBe("设备包含部件。设备发生故障。");
    expect(plan.coveredChars).toBe(plan.totalChars);
    expect(plan.truncatedChars).toBe(0);
  });

  it("splits on paragraph boundaries and respects maxChars", () => {
    const paragraph = "设备台账记录设备编号、名称与安装位置。\n\n";
    const text = paragraph.repeat(30);
    const plan = splitIntoChunks(text, { maxChars: 200, overlap: 40 });
    expect(plan.chunks.length).toBeGreaterThan(2);
    for (const chunk of plan.chunks) {
      expect(chunk.text.length).toBeLessThanOrEqual(200);
    }
    expect(plan.coveredChars).toBe(text.length);
  });

  it("repeats overlap between consecutive chunks", () => {
    const text = Array.from({ length: 120 }, (_, index) => `第${index}行：设备部件故障记录。`).join("\n");
    const plan = splitIntoChunks(text, { maxChars: 200, overlap: 40 });
    expect(plan.chunks.length).toBeGreaterThan(1);
    const second = plan.chunks[1];
    const first = plan.chunks[0];
    expect(second.start).toBeLessThan(first.end);
    expect(second.start).toBeGreaterThan(0);
  });

  it("reports truncated tail when the chunk cap is reached", () => {
    const text = "设备部件。".repeat(2000);
    const plan = splitIntoChunks(text, { maxChars: 200, overlap: 20, maxChunks: 3 });
    expect(plan.chunks).toHaveLength(3);
    expect(plan.truncatedChars).toBeGreaterThan(0);
    expect(plan.coveredChars).toBe(plan.chunks[2].end);
  });

  it("does not split a surrogate pair", () => {
    const text = `${"设".repeat(199)}🚀${"部".repeat(60)}`;
    const plan = splitIntoChunks(text, { maxChars: 200, overlap: 0 });
    for (const chunk of plan.chunks) {
      const last = chunk.text.charCodeAt(chunk.text.length - 1);
      const startsLow = chunk.text.charCodeAt(0) >= 0xdc00 && chunk.text.charCodeAt(0) <= 0xdfff;
      expect(last >= 0xd800 && last <= 0xdbff).toBe(false);
      expect(startsLow).toBe(false);
    }
  });
});

const candidates: Candidate[] = [
  { id: "equip", label: "设备", kind: "object" },
  { id: "component", label: "部件", kind: "object" },
  { id: "fault", label: "故障", kind: "object", aliases: ["异常", "告警"] },
  { id: "work_order", label: "维修工单", kind: "object" },
];

describe("pickCandidateSubset", () => {
  it("keeps candidates that are mentioned in the chunk", () => {
    const picked = pickCandidateSubset("设备由部件组成，设备发生故障时产生维修工单。", candidates);
    expect(picked.candidates.map((item) => item.id)).toEqual([
      "equip",
      "component",
      "fault",
      "work_order",
    ]);
    expect(picked.dropped).toBe(0);
  });

  it("drops candidates with no mention and reports the count", () => {
    const picked = pickCandidateSubset("只提到了设备台账。", candidates);
    expect(picked.candidates.map((item) => item.id)).toEqual(["equip"]);
    expect(picked.dropped).toBe(3);
  });

  it("matches aliases and is stable for equal scores", () => {
    const picked = pickCandidateSubset("出现异常与告警。", candidates);
    expect(picked.candidates.map((item) => item.id)).toEqual(["fault"]);
  });

  it("keeps the whole list when nothing is mentioned (best effort)", () => {
    const picked = pickCandidateSubset("这段文字没有任何候选名称。", candidates);
    expect(picked.candidates).toHaveLength(candidates.length);
    expect(picked.dropped).toBe(0);
  });

  it("enforces maxCandidates", () => {
    const picked = pickCandidateSubset("设备 部件 故障 维修工单", candidates, { maxCandidates: 2 });
    expect(picked.candidates).toHaveLength(2);
    expect(picked.dropped).toBe(2);
  });

  it("selects a subset per chunk", () => {
    const plan = splitIntoChunks(
      `${"设备台账。\n\n".repeat(12)}${"部件清单。\n\n".repeat(12)}${"维修工单记录。\n\n".repeat(12)}`,
      { maxChars: 200, overlap: 20 },
    );
    const selections = selectCandidatesForChunks(plan.chunks, candidates);
    expect(selections).toHaveLength(plan.chunks.length);
    expect(selections[0].chunkIndex).toBe(0);
    expect(selections.every((item) => item.candidates.length > 0)).toBe(true);
  });
});

describe("mergeChunkIrResults", () => {
  it("dedups objects and relations and keeps first metadata", () => {
    const merged = mergeChunkIrResults([
      {
        chunkIndex: 0,
        raw: {
          networkId: "ops",
          networkName: "设备运维",
          objectTypes: [
            { id: "equip", name: "设备" },
            { id: "component", name: "部件" },
          ],
          relations: [{ id: "has_part", name: "包含部件", source: "equip", target: "component" }],
          actionTypes: [{ id: "act_create", name: "创建设备" }],
        },
      },
      {
        chunkIndex: 1,
        raw: {
          networkName: "另一个名字",
          objectTypes: [
            { id: "equip", name: "设备（重复）" },
            { id: "fault", name: "故障" },
          ],
          relations: [
            { id: "has_part", name: "包含部件", source: "equip", target: "component" },
            { name: "发生故障", source: "equip", target: "fault" },
          ],
          actionTypes: [{ id: "act_create", name: "创建设备" }, { id: "act_close", name: "关闭工单" }],
          riskTypes: [{ id: "risk_overdue", name: "工单超期" }],
        },
      },
    ]);

    expect(merged.raw.networkId).toBe("ops");
    expect(merged.raw.networkName).toBe("设备运维");
    expect(merged.raw.objectTypes).toHaveLength(3);
    expect(merged.raw.relations).toHaveLength(2);
    expect(merged.raw.actionTypes).toHaveLength(2);
    expect(merged.stats.duplicateObjects).toBe(1);
    expect(merged.stats.duplicateRelations).toBe(1);
    expect(merged.stats.duplicateActionTypes).toBe(1);
    expect(merged.stats.riskTypes).toBe(1);
  });

  it("ignores invalid fragments", () => {
    const merged = mergeChunkIrResults([
      { chunkIndex: 0, raw: null },
      { chunkIndex: 1, raw: "not json" },
      { chunkIndex: 2, raw: { objectTypes: [{ id: "equip", name: "设备" }] } },
    ]);
    expect(merged.raw.objectTypes).toHaveLength(1);
    expect(merged.raw.relations).toHaveLength(0);
  });
});

describe("findDanglingRelations", () => {
  it("reports relations pointing at missing objects", () => {
    const dangling = findDanglingRelations({
      objectTypes: [{ id: "equip", name: "设备" }],
      relations: [
        { id: "ok", name: "包含部件", source: "equip", target: "alert" },
        { id: "empty", name: "孤立关系" },
      ],
    });
    expect(dangling).toEqual(["ok", "empty"]);
  });

  it("returns nothing when every endpoint exists", () => {
    const dangling = findDanglingRelations({
      objectTypes: [{ id: "equip", name: "设备" }, { id: "part", name: "部件" }],
      relations: [{ id: "ok", name: "包含部件", source: "equip", target: "part" }],
    });
    expect(dangling).toHaveLength(0);
  });
});

describe("runChunkedExtraction", () => {
  const longText = Array.from({ length: 40 }, (_, index) => `第${index}段：设备包含部件，部件发生故障。`).join("\n\n");

  it("merges fragments from every chunk", async () => {
    const run = await runChunkedExtraction({
      text: longText,
      options: { maxChars: 200, overlap: 20 },
      extract: async ({ chunkIndex }) => ({
        raw: {
          objectTypes: [
            { id: "equip", name: "设备" },
            { id: `chunk_${chunkIndex}`, name: `对象${chunkIndex}` },
          ],
          relations: [{ id: "has_part", name: "包含部件", source: "equip", target: "component" }],
        },
      }),
    });
    expect(run.failed).toBe(false);
    expect(run.outcomes.every((outcome) => outcome.ok)).toBe(true);
    expect(run.result.stats.duplicateRelations).toBeGreaterThan(0);
    expect(run.result.raw.objectTypes?.length).toBe(run.plan.chunks.length + 1);
  });

  it("keeps going when a chunk fails", async () => {
    const run = await runChunkedExtraction({
      text: longText,
      options: { maxChars: 200, overlap: 20 },
      extract: async ({ chunkIndex }) =>
        chunkIndex === 0
          ? { error: "timeout" }
          : { raw: { objectTypes: [{ id: "equip", name: "设备" }] } },
    });
    expect(run.failed).toBe(false);
    expect(run.failedChunks).toBe(1);
    expect(run.warnings.some((warning) => warning.includes("抽取失败"))).toBe(true);
    expect(run.result.raw.objectTypes).toHaveLength(1);
  });

  it("reports failure when every chunk fails", async () => {
    const run = await runChunkedExtraction({
      text: longText,
      options: { maxChars: 200, overlap: 20 },
      extract: async () => ({ error: "boom" }),
    });
    expect(run.failed).toBe(true);
    expect(run.failedChunks).toBe(run.plan.chunks.length);
  });

  it("warns when the chunk cap truncates the tail", async () => {
    const run = await runChunkedExtraction({
      text: longText,
      options: { maxChars: 200, overlap: 20, maxChunks: 2 },
      extract: async () => ({ raw: { objectTypes: [{ id: "equip", name: "设备" }] } }),
    });
    expect(run.plan.truncatedChars).toBeGreaterThan(0);
    expect(run.warnings.some((warning) => warning.includes("未参与抽取"))).toBe(true);
  });

  it("limits concurrency", async () => {
    let active = 0;
    let peak = 0;
    await runChunkedExtraction({
      text: longText,
      options: { maxChars: 120, overlap: 10 },
      concurrency: 2,
      extract: async () => {
        active += 1;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setTimeout(resolve, 5));
        active -= 1;
        return { raw: {} };
      },
    });
    expect(peak).toBeLessThanOrEqual(2);
  });

  it("sends a per-chunk candidate whitelist", async () => {
    const seen: number[] = [];
    await runChunkedExtraction({
      text: longText,
      options: { maxChars: 200, overlap: 20 },
      candidates,
      maxCandidates: 2,
      extract: async ({ candidates: chunkCandidates }) => {
        seen.push(chunkCandidates.length);
        return { raw: {} };
      },
    });
    expect(seen.length).toBeGreaterThan(1);
    expect(Math.max(...seen)).toBeLessThanOrEqual(2);
  });
});
