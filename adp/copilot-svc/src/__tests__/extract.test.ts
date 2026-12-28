import { zipSync, strToU8 } from "fflate";
import { describe, expect, it } from "vitest";

import { extractDocument, extractRecords, extractTables, SUPPORTED_EXTENSIONS } from "../extract.js";

const toBuffer = (text: string): Buffer => Buffer.from(text, "utf8");

describe("delimited file encoding", () => {
  it.each(["\uFEFF", ""])("preserves UTF-8 customer fields and leading zeros with prefix %j", async (prefix) => {
    const data = toBuffer(prefix + 'level,customer_id,customer_name,status\r\n黄金,000123,"客户,甲",正常\r\n');
    const [table] = await extractRecords("客户.csv", data);
    expect(table.headers).toEqual(["level", "customer_id", "customer_name", "status"]);
    expect(table.records).toEqual([
      { level: "黄金", customer_id: "000123", customer_name: "客户,甲", status: "正常" },
    ]);
    const [sample] = await extractTables("客户.csv", data);
    expect(sample.headers).toEqual(table.headers);
    expect(sample.samples[0]).toEqual(["黄金", "000123", "客户,甲", "正常"]);
  });

  it("reads UTF-16 TSV exported by Excel", async () => {
    const data = Buffer.from("\uFEFF编号\t状态\r\n0001\t冻结\r\n", "utf16le");
    const [table] = await extractRecords("客户.tsv", data);
    expect(table.records).toEqual([{ 编号: "0001", 状态: "冻结" }]);
  });

  it("reads GBK CSV without a BOM", async () => {
    const data = Buffer.concat([toBuffer("id,status\n001,"), Buffer.from("d5fdb3a3", "hex")]);
    const [table] = await extractRecords("客户.csv", data);
    expect(table.records).toEqual([{ id: "001", status: "正常" }]);
  });

  it("rejects malformed UTF-8 instead of guessing another encoding after a BOM", async () => {
    const data = Buffer.concat([toBuffer("\uFEFFid,status\n001,"), Buffer.from("d5fdb3a3", "hex")]);
    await expect(extractRecords("客户.csv", data)).rejects.toThrow("UTF-8");
  });
});

describe("extractDocument", () => {
  it("passes csv text through", async () => {
    const result = await extractDocument("设备台账.csv", toBuffer("设备编号,设备名称\nEQ-001,空压机"));
    expect(result.text).toContain("EQ-001");
    expect(result.characters).toBeGreaterThan(0);
  });

  it("turns create-table sql into schema text", async () => {
    const sql = [
      "CREATE TABLE `device` (",
      "  `id` varchar(64) NOT NULL COMMENT '主键',",
      "  `device_name` varchar(128) COMMENT '设备名称',",
      "  PRIMARY KEY (`id`)",
      ") ENGINE=InnoDB;",
    ].join("\n");
    const result = await extractDocument("schema.sql", toBuffer(sql));
    expect(result.text).toContain("## 表 device");
    expect(result.text).toContain("- id VARCHAR：主键");
    expect(result.text).toContain("- device_name VARCHAR：设备名称");
  });

  it("extracts slide text from pptx", async () => {
    const slideXml =
      '<?xml version="1.0"?><p:sld xmlns:p="p" xmlns:a="a"><a:t>设备包含部件</a:t><a:t>部件发生故障</a:t></p:sld>';
    const archive = zipSync({ "ppt/slides/slide1.xml": strToU8(slideXml) });
    const result = await extractDocument("方案.pptx", Buffer.from(archive));
    expect(result.text).toContain("第 1 页");
    expect(result.text).toContain("设备包含部件");
  });

  it("strips html tags", async () => {
    const html = "<html><head><style>p{}</style></head><body><h1>设备</h1><p>包含部件</p></body></html>";
    const result = await extractDocument("notes.html", toBuffer(html));
    expect(result.text).toContain("设备");
    expect(result.text).toContain("包含部件");
    expect(result.text).not.toContain("<h1>");
  });

  it("rejects legacy doc with an actionable hint", async () => {
    await expect(extractDocument("old.doc", toBuffer("x"))).rejects.toThrow(/另存为 .docx/);
  });

  it("keeps the advertised extension list in sync", () => {
    expect(SUPPORTED_EXTENSIONS).toContain(".xls");
    expect(SUPPORTED_EXTENSIONS).toContain(".pptx");
    expect(SUPPORTED_EXTENSIONS).toContain(".sql");
  });
});
