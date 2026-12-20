import { describe, expect, it } from "vitest";

import {
  buildSchemaBaseline,
  classifyTableRole,
  computeBaselineQuality,
  mergeLlmEnrichment,
} from "../schema-baseline.js";
import type { Schema, SchemaTable } from "../schema.js";

const table = (
  name: string,
  columns: SchemaTable["columns"],
  foreignKeys: SchemaTable["foreignKeys"] = [],
  comment?: string,
): SchemaTable => ({ name, columns, foreignKeys, ...(comment ? { comment } : {}) });

const column = (
  name: string,
  type = "varchar(32)",
  options: { primaryKey?: boolean; comment?: string } = {},
) => ({ name, type, ...options });

const schemaOf = (tables: SchemaTable[], hasComments = true): Schema => ({
  dialect: "mysql",
  tables,
  hasComments,
});

const BUSINESS_SCHEMA = schemaOf([
  table(
    "t_equip",
    [
      column("equip_code", "varchar(32)", { primaryKey: true, comment: "设备编号" }),
      column("equip_name", "varchar(64)", { comment: "设备名称" }),
      column("equip_type", "varchar(32)", { comment: "设备类型" }),
      column("run_status", "varchar(16)", { comment: "运行状态" }),
    ],
    [
      { column: "equip_type", refTable: "t_dict_equip_type", refColumn: "type_code" },
    ],
    "设备台账",
  ),
  table(
    "t_dict_equip_type",
    [column("type_code", "varchar(32)", { primaryKey: true }), column("type_name", "varchar(64)")],
    [],
    "设备类型字典",
  ),
  table(
    "t_equip_part",
    [
      column("equip_code", "varchar(32)", { primaryKey: true }),
      column("part_no", "varchar(32)", { primaryKey: true }),
    ],
    [
      { column: "equip_code", refTable: "t_equip", refColumn: "equip_code" },
      { column: "part_no", refTable: "t_part", refColumn: "part_no" },
    ],
  ),
  table(
    "t_part",
    [column("part_no", "varchar(32)", { primaryKey: true, comment: "部件编号" }), column("part_name", "varchar(64)")],
    [],
    "部件清单",
  ),
  table(
    "t_work_order",
    [
      column("order_no", "varchar(32)", { primaryKey: true, comment: "工单编号" }),
      column("fault_no", "varchar(32)", { comment: "故障编号" }),
      column("order_status", "varchar(16)", { comment: "工单状态" }),
      column("created_at", "datetime", { comment: "创建时间" }),
    ],
    [{ column: "fault_no", refTable: "t_fault", refColumn: "fault_no" }],
    "维修工单",
  ),
  table(
    "t_fault",
    [
      column("fault_no", "varchar(32)", { primaryKey: true, comment: "故障编号" }),
      column("equip_code", "varchar(32)", { comment: "设备编号" }),
      column("severity", "varchar(16)", { comment: "严重程度" }),
    ],
    [{ column: "equip_code", refTable: "t_equip", refColumn: "equip_code" }],
    "故障记录",
  ),
  table(
    "t_sys_log",
    [column("id", "bigint", { primaryKey: true }), column("content", "text")],
    [],
    "系统日志",
  ),
]);

describe("classifyTableRole", () => {
  it("classifies entity / code / junction / log tables", () => {
    const equip = BUSINESS_SCHEMA.tables[0];
    const code = BUSINESS_SCHEMA.tables[1];
    const junction = BUSINESS_SCHEMA.tables[2];
    const log = BUSINESS_SCHEMA.tables[6];
    expect(classifyTableRole(equip)).toBe("entity");
    expect(classifyTableRole(code)).toBe("code");
    expect(classifyTableRole(junction)).toBe("junction");
    expect(classifyTableRole(log)).toBe("log");
  });
});

describe("buildSchemaBaseline", () => {
  it("builds the object structure from tables and foreign keys", () => {
    const baseline = buildSchemaBaseline(BUSINESS_SCHEMA, "设备运维");
    const ids = baseline.ir.objectTypes.map((object) => object.id).sort();
    expect(ids).toEqual(["equip", "fault", "part", "work_order"]);
    expect(baseline.ir.objectTypes.every((object) => object.sourceTable)).toBe(true);

    const equip = baseline.ir.objectTypes.find((object) => object.sourceTable === "t_equip");
    expect(equip?.primaryKey).toBe("equip_code");
    expect(equip?.displayKey).toBe("equip_name");
    expect(equip?.properties.map((property) => property.mappedField)).toContain("equip_name");

    const faultToEquip = baseline.ir.relations.find(
      (relation) =>
        relation.name.includes("设备") && relation.target === "equip" && relation.source === "fault",
    );
    expect(faultToEquip?.cardinality).toBe("N:1");
    expect(faultToEquip?.mapping?.[0]).toEqual({
      sourceProperty: "equip_code",
      targetProperty: "equip_code",
    });
  });

  it("demotes code tables to enum hints and turns junction tables into N:N relations", () => {
    const baseline = buildSchemaBaseline(BUSINESS_SCHEMA, "设备运维");
    const equip = baseline.ir.objectTypes.find((object) => object.sourceTable === "t_equip");
    const typeProperty = equip?.properties.find((property) => property.mappedField === "equip_type");
    expect(typeProperty?.description).toContain("枚举");
    expect(baseline.decisions.find((decision) => decision.table === "t_dict_equip_type")?.role).toBe("code");

    const manyToMany = baseline.ir.relations.find((relation) => relation.cardinality === "N:N");
    expect(manyToMany).toBeDefined();
    expect(baseline.summary.demotedTables).toBe(1);
    expect(baseline.summary.ignoredTables).toBe(1);
  });

  it("creates a containment relation for detail tables", () => {
    const detailSchema = schemaOf([
      table("t_order", [column("order_no", "varchar(32)", { primaryKey: true }), column("title")], [], "订单"),
      table(
        "t_order_item",
        [
          column("item_no", "varchar(32)", { primaryKey: true }),
          column("order_no", "varchar(32)"),
          column("sku", "varchar(32)"),
          column("qty", "integer"),
        ],
        [{ column: "order_no", refTable: "t_order", refColumn: "order_no" }],
        "订单明细",
      ),
    ]);
    const baseline = buildSchemaBaseline(detailSchema, "订单");
    const containment = baseline.ir.relations.find((relation) => relation.name.startsWith("包含"));
    expect(containment?.cardinality).toBe("1:N");
    expect(containment?.source).toBe("order");
    expect(containment?.target).toBe("order_item");
  });

  it("reports quality metrics and open questions", () => {
    const baseline = buildSchemaBaseline(BUSINESS_SCHEMA, "设备运维");
    expect(baseline.quality.objectCoverage).toBeGreaterThanOrEqual(0.99);
    expect(baseline.quality.relationRecall).toBeGreaterThanOrEqual(0.8);
    expect(baseline.quality.mappedProperties).toBeGreaterThan(0);
    expect(baseline.questions.some((question) => question.includes("选项值"))).toBe(true);
    expect(baseline.questions.some((question) => /码表|主键|外键|枚举/.test(question))).toBe(false);
  });

  it("works without comments and keeps column names as mapped fields", () => {
    const noCommentSchema: Schema = {
      dialect: "mysql",
      hasComments: false,
      tables: [
        table("t_device", [
          column("device_id", "int", { primaryKey: true }),
          column("device_name", "varchar(64)"),
          column("status_code", "varchar(16)"),
        ]),
      ],
    };
    const ir = {
      networkId: "",
      networkName: "x",
      objectTypes: [],
      relations: [],
    };
    const quality = computeBaselineQuality(ir, noCommentSchema);
    expect(quality.tables).toBe(1);

    const baseline = buildSchemaBaseline(noCommentSchema, "x");
    expect(baseline.ir.objectTypes[0].properties.map((property) => property.mappedField)).toEqual([
      "device_id",
      "device_name",
      "status_code",
    ]);
    expect(baseline.questions.some((question) => question.includes("没有业务说明"))).toBe(true);
    expect(baseline.questions.some((question) => /主键|外键|表名|字段名/.test(question))).toBe(false);
  });
});

describe("mergeLlmEnrichment", () => {
  it("applies model names/descriptions but drops invented objects", () => {
    const baseline = buildSchemaBaseline(BUSINESS_SCHEMA, "设备运维");
    const enriched = mergeLlmEnrichment(baseline.ir, {
      objectTypes: [
        { id: "equip", name: "生产设备", description: "车间内的生产设备台账" },
        { id: "ghost_object", name: "模型编造的对象", properties: [] },
      ],
      actionTypes: [
        { id: "a1", name: "创建工单", actionType: "add", boundObject: "work_order" },
        { id: "a2", name: "越界动作", actionType: "modify", boundObject: "ghost_object" },
      ],
      riskTypes: [{ id: "r1", name: "工单超期", policies: ["超过 24 小时升级"] }],
    });

    expect(enriched.dropped).toBe(1);
    const equip = enriched.ir.objectTypes.find((object) => object.id === "equip");
    expect(equip?.name).toBe("生产设备");
    expect(equip?.description).toContain("车间");
    expect(enriched.ir.actionTypes?.length).toBe(1);
    expect(enriched.ir.actionTypes?.[0].name).toBe("创建工单");
    expect(enriched.ir.riskTypes?.length).toBe(1);
  });
});
