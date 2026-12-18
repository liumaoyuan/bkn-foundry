import { describe, expect, it } from "vitest";

import { buildExtractSystemPrompt } from "../llm.js";

describe("buildExtractSystemPrompt", () => {
  it("adds table coverage and ownership constraints for tabular uploads", () => {
    const prompt = buildExtractSystemPrompt({ tabular: true });

    expect(prompt).toContain("每张独立数据表");
    expect(prompt).toContain("不得把其他对象的字段并入主表");
    expect(prompt).toContain("自己的业务编号");
    expect(prompt).not.toContain("必须含 id");
    expect(prompt).not.toMatch(/海军|军官|军衔|学历|经历|导弹/);
  });
});
