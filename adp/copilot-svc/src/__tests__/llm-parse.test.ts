import { describe, expect, it } from "vitest";

import { parseChangesText, parseFirstJson, parseOpsPayload } from "../llm-parse.js";

describe("llm-parse", () => {
  it("parses json wrapped in code fences and prose", () => {
    const content = "好的，这是结果：\n```json\n{ \"objectTypes\": [{ \"id\": \"a\", \"name\": \"设备\" }] }\n```\n请确认。";
    const parsed = parseFirstJson(content) as { objectTypes?: Array<{ id: string }> } | null;
    expect(parsed?.objectTypes?.[0]?.id).toBe("a");
  });

  it("repairs full-width punctuation and trailing commas", () => {
    const content = '{“ops”：[{"kind":"object.add","object":{"id":"b"}}，]}';
    const parsed = parseFirstJson(content) as { ops?: Array<{ kind: string }> } | null;
    expect(parsed?.ops?.[0]?.kind).toBe("object.add");
  });

  it("splits reply and payload by the changes marker", () => {
    const text = "已新增设备对象。\n@@CHANGES@@\n{\"ops\":[{\"kind\":\"object.add\"}]}";
    const parsed = parseChangesText(text);
    expect(parsed.reply).toBe("已新增设备对象。");
    expect(parseOpsPayload(parsed.payload).ops?.length).toBe(1);
  });

  it("accepts alternative markers and missing separator", () => {
    const withMarker = parseChangesText("回复\n@@变更@@\n{\"ops\":[]}");
    expect(withMarker.reply).toBe("回复");
    const noMarker = parseChangesText("已更新草案。\n{\"ops\":[{\"kind\":\"relation.add\"}]}");
    expect(noMarker.reply).toBe("已更新草案。");
    expect(parseOpsPayload(noMarker.payload).ops?.length).toBe(1);
  });

  it("unwraps ops arrays and nested stringified ops", () => {
    expect(parseOpsPayload('[{"kind":"object.add"}]').ops?.length).toBe(1);
    expect(parseOpsPayload('{"operations":[{"kind":"object.remove"}]}').ops?.length).toBe(1);
    expect(parseOpsPayload('{"ops":["{\\"kind\\":\\"relation.remove\\"}"]}').ops?.length).toBe(1);
  });

  it("normalizes structured clarification questions and options", () => {
    const parsed = parseOpsPayload({
      ops: [],
      clarifications: [
        {
          question: "「物流源」按哪种粒度建模？",
          description: "这会决定后续关系的表达方式。",
          options: [
            {
              label: "承运商主体",
              description: "一个物流源可以关联多个运单",
              recommended: true,
            },
            "具体发货渠道或线路",
          ],
        },
      ],
    });

    expect(parsed.clarifications).toEqual([
      {
        question: "「物流源」按哪种粒度建模？",
        description: "这会决定后续关系的表达方式。",
        options: [
          {
            label: "承运商主体",
            description: "一个物流源可以关联多个运单",
            recommended: true,
          },
          { label: "具体发货渠道或线路" },
        ],
      },
    ]);
  });

  it("returns empty ops for plain text", () => {
    const parsed = parseChangesText("没有需要修改的内容。");
    expect(parsed.reply).toContain("没有需要修改");
    expect(parseOpsPayload(parsed.payload).ops).toBeUndefined();
  });
});
