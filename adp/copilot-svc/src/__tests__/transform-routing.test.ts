import { describe, expect, it } from "vitest";
import {
  instanceKeyFromDocument,
  transformRecords,
  validateImportMapping,
  type ImportMapping,
} from "../data-import.js";

const mapping: ImportMapping = {
  objects: [
    {
      objectTypeId: "ship",
      objectTypeName: "舰艇",
      primaryKeyColumn: "ship_id",
      fields: [
        { sourceColumn: "ship_id", propertyName: "ship_id", type: "string" },
        {
          sourceColumn: "ship_class",
          propertyName: "ship_class",
          type: "string",
        },
      ],
    },
    {
      objectTypeId: "officer",
      objectTypeName: "军官",
      primaryKeyColumn: "officer_id",
      fields: [
        {
          sourceColumn: "officer_id",
          propertyName: "officer_id",
          type: "string",
        },
        { sourceColumn: "name", propertyName: "name", type: "string" },
      ],
    },
  ],
};

describe("transformRecords row routing", () => {
  it("routes each row to a single object type instead of writing all types", () => {
    const rows = [
      { ship_id: "S1", ship_class: "驱逐舰" },
      { officer_id: "O1", name: "张三" },
      { ship_id: "S2", ship_class: "护卫舰" },
    ];
    const result = transformRecords(rows, mapping);
    expect(result.documents.ship).toHaveLength(2);
    expect(result.documents.officer).toHaveLength(1);
    expect(result.stats.byObjectType).toEqual({ ship: 2, officer: 1 });
    expect(result.stats.documents).toBe(3);
    expect(result.stats.skipped).toBe(0);
  });

  it("records skipped reasons when a row matches no object type", () => {
    const result = transformRecords([{ something: "x" }], mapping);
    expect(result.stats.documents).toBe(0);
    expect(result.stats.skipped).toBe(1);
    expect(result.stats.skippedReasons?.no_object_match).toBe(1);
  });

  it("dedupes repeated business keys inside one object type", () => {
    const rows = [
      { ship_id: "S1", ship_class: "驱逐舰" },
      { ship_id: "S1", ship_class: "驱逐舰改" },
    ];
    const result = transformRecords(rows, mapping);
    expect(result.documents.ship).toHaveLength(1);
    expect(result.stats.deduped).toBe(1);
  });

  it("uses the last source row for the mount target when a business key repeats", () => {
    const result = transformRecords(
      [
        {
          __record_id: "record-1",
          __stable_record_id: "stable-1",
          ship_id: "S1",
          ship_class: "旧值",
        },
        {
          __record_id: "record-2",
          __stable_record_id: "stable-2",
          ship_id: "S1",
          ship_class: "新值",
        },
      ],
      { objects: [mapping.objects[0]] },
    );

    expect(result.mountTargets?.ship).toEqual([
      {
        instanceKeyProperty: "ship_id",
        instanceKey: "S1",
        recordId: "record-2",
        stableRecordId: "stable-2",
      },
    ]);
  });

  it("generates a stable system identity without a business primary key", () => {
    const result = transformRecords(
      [
        {
          __record_id: "record-1",
          __stable_record_id: "stable-1",
          ship_class: "驱逐舰",
        },
      ],
      {
        identityMode: "system",
        objects: [
          {
            objectTypeId: "ship",
            objectTypeName: "舰艇",
            fields: [
              {
                sourceColumn: "ship_class",
                propertyName: "ship_class",
                type: "string",
              },
            ],
          },
        ],
      },
    );

    expect(result.documents.ship[0]?.id).toBe("auto_stable-1");
    expect(result.mountTargets?.ship).toEqual([
      {
        instanceKeyProperty: "id",
        instanceKey: "auto_stable-1",
        recordId: "record-1",
        stableRecordId: "stable-1",
      },
    ]);
  });

  it("generates the same system identity for equivalent file rows", () => {
    const mapping: ImportMapping = {
      identityMode: "system",
      objects: [
        {
          objectTypeId: "ship",
          objectTypeName: "舰艇",
          fields: [
            {
              sourceColumn: "ship_class",
              propertyName: "ship_class",
              type: "string",
            },
            {
              sourceColumn: "status",
              propertyName: "status",
              type: "string",
            },
          ],
        },
      ],
    };
    const first = transformRecords(
      [{ ship_class: "驱逐舰", status: "正常" }],
      mapping,
    );
    const second = transformRecords(
      [{ status: "正常", ship_class: "驱逐舰" }],
      mapping,
    );

    expect(first.documents.ship[0]?.id).toBe(
      second.documents.ship[0]?.id,
    );
    expect(String(first.documents.ship[0]?.id)).toMatch(/^auto_[0-9a-f]{24}$/);
  });

  it("skips rows with a missing declared primary key", () => {
    const result = transformRecords([{ ship_id: "", ship_class: "驱逐舰" }], {
      objects: [mapping.objects[0]],
    });
    expect(result.documents.ship).toEqual([]);
    expect(result.stats.skipped).toBe(1);
    expect(result.stats.skippedReasons?.missing_primary_key).toBe(1);
  });
});

describe("instanceKeyFromDocument", () => {
  it("can derive one instance key for a successfully written row", () => {
    expect(
      instanceKeyFromDocument(
        { device_code: "EQ-003", id: "EQ-003" },
        "device_code",
      ),
    ).toBe("EQ-003");
  });
});

describe("validateImportMapping", () => {
  const objectTypes = [
    {
      id: "device",
      name: "设备",
      primary_keys: ["device_code"],
      data_properties: [
        { name: "device_code", type: "string" },
        { name: "device_name", type: "string" },
      ],
    },
  ];

  it("accepts manual mappings with different source and target names", () => {
    expect(
      validateImportMapping(
        {
          objects: [
            {
              objectTypeId: "device",
              objectTypeName: "设备",
              primaryKeyColumn: "设备编号",
              fields: [
                {
                  sourceColumn: "设备编号",
                  propertyName: "device_code",
                  type: "string",
                },
                {
                  sourceColumn: "设备名称",
                  propertyName: "device_name",
                  type: "string",
                },
              ],
            },
          ],
        },
        objectTypes,
        [{ 设备编号: "EQ-001", 设备名称: "一号设备" }],
      ),
    ).toEqual([]);
  });

  it("rejects unknown and duplicate target properties", () => {
    const errors = validateImportMapping(
      {
        objects: [
          {
            objectTypeId: "device",
            objectTypeName: "设备",
            primaryKeyColumn: "id",
            fields: [
              {
                sourceColumn: "id",
                propertyName: "device_code",
                type: "string",
              },
              {
                sourceColumn: "name",
                propertyName: "device_code",
                type: "string",
              },
              {
                sourceColumn: "unknown",
                propertyName: "not_exists",
                type: "string",
              },
            ],
          },
        ],
      },
      objectTypes,
      [{ id: "EQ-001", name: "一号设备", unknown: "x" }],
    );
    expect(errors).toContain("属性 device_code 被多个源字段重复映射");
    expect(errors).toContain("对象类型 设备 不存在属性 not_exists");
  });

  it("rejects a missing primary-key mapping", () => {
    const errors = validateImportMapping(
      {
        objects: [
          {
            objectTypeId: "device",
            objectTypeName: "设备",
            fields: [
              {
                sourceColumn: "name",
                propertyName: "device_name",
                type: "string",
              },
            ],
          },
        ],
      },
      objectTypes,
      [{ name: "一号设备" }],
    );
    expect(errors).toContain("对象类型 设备 必须映射主键属性 device_code");
  });

  it("accepts system identities without mapping a configured business key", () => {
    const errors = validateImportMapping(
      {
        identityMode: "system",
        objects: [
          {
            objectTypeId: "device",
            objectTypeName: "设备",
            fields: [
              {
                sourceColumn: "name",
                propertyName: "device_name",
                type: "string",
              },
            ],
          },
        ],
      },
      objectTypes,
      [{ name: "一号设备" }],
    );
    expect(errors).toEqual([]);
  });
});
