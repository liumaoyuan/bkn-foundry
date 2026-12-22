import { describe, expect, it } from "vitest";

import { buildStagedPrompts } from "../llm-staged.js";

describe("buildStagedPrompts", () => {
  it("uses general relations and strict ownership rules for tabular data", () => {
    const prompts = buildStagedPrompts({ tabular: true });

    expect(prompts.objects).toContain("每张独立数据表");
    expect(prompts.objects).toContain("不得把其他对象的字段并入主表");
    expect(prompts.objects).toContain("不要虚构 id");
    expect(prompts.relations).not.toContain("舰艇归属");
    expect(prompts.objects).not.toMatch(/海军|军官|军衔|学历|经历|履历/);
    expect(prompts.relations).not.toMatch(/驻泊于|舰艇/);
    expect(prompts.relations).toContain("不要为了凑数量编造关系");
  });

  it("extracts risks without generating action types", () => {
    const prompts = buildStagedPrompts();

    expect(prompts.actions).toContain('"riskTypes":[');
    expect(prompts.actions).not.toContain('"actionTypes":[');
    expect(prompts.actions).toContain("不要生成行动类型");
  });
});
