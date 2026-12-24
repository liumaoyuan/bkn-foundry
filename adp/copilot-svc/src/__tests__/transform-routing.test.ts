import { describe, expect, it } from "vitest";
import {
  boundResourceIdsByObjectType,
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

  it("projects a wide observation row into every specialized object type", () => {
    const result = transformRecords(
      [
        {
          __stable_record_id: "weather-row-1",
          date: "2025-08-31",
          temperature: 27.9,
          pressure: 1008,
          wave_height: 0.6,
          wave_period: 7.5,
          tide_range: 0.48,
          tide_level: 1.04,
        },
      ],
      {
        identityMode: "system",
        routingMode: "project",
        objects: [
          {
            objectTypeId: "weather",
            objectTypeName: "气象数据",
            fields: [
              { sourceColumn: "date", propertyName: "date", type: "datetime" },
              { sourceColumn: "temperature", propertyName: "temperature", type: "number" },
              { sourceColumn: "pressure", propertyName: "pressure", type: "number" },
            ],
          },
          {
            objectTypeId: "sea",
            objectTypeName: "海况数据",
            fields: [
              { sourceColumn: "date", propertyName: "date", type: "datetime" },
              { sourceColumn: "wave_height", propertyName: "wave_height", type: "number" },
              { sourceColumn: "wave_period", propertyName: "wave_period", type: "number" },
            ],
          },
          {
            objectTypeId: "tide",
            objectTypeName: "潮汐数据",
            fields: [
              { sourceColumn: "date", propertyName: "date", type: "datetime" },
              { sourceColumn: "tide_range", propertyName: "tide_range", type: "number" },
              { sourceColumn: "tide_level", propertyName: "tide_level", type: "number" },
            ],
          },
        ],
      },
    );

    expect(result.stats.byObjectType).toEqual({ weather: 1, sea: 1, tide: 1 });
    expect(result.documents.weather[0]).toMatchObject({ temperature: 27.9 });
    expect(result.documents.sea[0]).toMatchObject({ wave_height: 0.6 });
    expect(result.documents.tide[0]).toMatchObject({ tide_range: 0.48 });
  });

  it("skips a projected object when only one incidental exclusive field is populated", () => {
    const result = transformRecords(
      [
        {
          date: "2025-08-31",
          temperature: 27.9,
          pressure: 1008,
          wave_height: 0.6,
        },
      ],
      {
        identityMode: "system",
        routingMode: "project",
        objects: [
          {
            objectTypeId: "weather",
            objectTypeName: "气象数据",
            fields: [
              { sourceColumn: "date", propertyName: "date", type: "datetime" },
              { sourceColumn: "temperature", propertyName: "temperature", type: "number" },
              { sourceColumn: "pressure", propertyName: "pressure", type: "number" },
            ],
          },
          {
            objectTypeId: "sea",
            objectTypeName: "海况数据",
            fields: [
              { sourceColumn: "date", propertyName: "date", type: "datetime" },
              { sourceColumn: "wave_height", propertyName: "wave_height", type: "number" },
              { sourceColumn: "wave_period", propertyName: "wave_period", type: "number" },
            ],
          },
        ],
      },
    );

    expect(result.stats.byObjectType).toEqual({ weather: 1, sea: 0 });
  });

  it("does not copy an ambiguous shared-column row into two object types", () => {
    const result = transformRecords(
      [{ id: "PORT-1", name: "海军左营军港" }],
      {
        objects: [
          {
            objectTypeId: "fleet",
            objectTypeName: "舰队",
            primaryKeyColumn: "id",
            fields: [
              { sourceColumn: "id", propertyName: "id", type: "string" },
              { sourceColumn: "name", propertyName: "name", type: "string" },
            ],
          },
          {
            objectTypeId: "military_harbor",
            objectTypeName: "军港",
            primaryKeyColumn: "id",
            fields: [
              { sourceColumn: "id", propertyName: "id", type: "string" },
              { sourceColumn: "name", propertyName: "name", type: "string" },
            ],
          },
        ],
      },
    );

    expect(result.documents.fleet).toHaveLength(1);
    expect(result.documents.military_harbor).toEqual([]);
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

  it("generates a stable system identity without a business primary key", () => {
    const result = transformRecords(
      [
        {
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

  it("writes fixed context values without requiring a source column", () => {
    const result = transformRecords(
      [{ ship_class: "驱逐舰" }],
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
              {
                sourceColumn: "__context_fleet",
                propertyName: "fleet_ref",
                type: "string",
                fixedValue: "FLEET_1",
              },
            ],
          },
        ],
      },
    );

    expect(result.documents.ship[0]).toMatchObject({
      ship_class: "驱逐舰",
      fleet_ref: "FLEET_1",
    });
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

  it("accepts fixed context mappings that have no source column", () => {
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
              {
                sourceColumn: "__context_owner",
                propertyName: "device_code",
                type: "string",
                fixedValue: "OWNER_1",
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

  it("rejects ambiguous or non-independent mappings in project mode", () => {
    const errors = validateImportMapping(
      {
        identityMode: "system",
        routingMode: "project",
        objects: [
          {
            objectTypeId: "fleet",
            objectTypeName: "舰队",
            fields: [
              { sourceColumn: "id", propertyName: "id", type: "string" },
              { sourceColumn: "name", propertyName: "name", type: "string" },
            ],
          },
          {
            objectTypeId: "military_harbor",
            objectTypeName: "军港",
            fields: [
              { sourceColumn: "id", propertyName: "id", type: "string" },
              { sourceColumn: "name", propertyName: "name", type: "string" },
            ],
          },
        ],
      },
      [
        {
          id: "fleet",
          name: "舰队",
          data_properties: [
            { name: "id", type: "string" },
            { name: "name", type: "string" },
          ],
        },
        {
          id: "military_harbor",
          name: "军港",
          data_properties: [
            { name: "id", type: "string" },
            { name: "name", type: "string" },
          ],
        },
      ],
      [{ id: "PORT-1", name: "左营军港" }],
    );

    expect(errors.join(" ")).toContain("完全相同的源字段");
    expect(errors.join(" ")).toContain("缺少专属源字段");
  });
});

describe("bound resource selection", () => {
  it("uses the object type's current binding instead of stale import history", () => {
    const bound = boundResourceIdsByObjectType([
      {
        id: "weather_data",
        data_source: {
          type: "resource",
          id: "resource-current",
          name: "current",
        },
      },
      {
        id: "sea_state_data",
        data_source: { type: "database", id: "external", name: "external" },
      },
      {
        id: "tide_data",
        data_source: null,
      },
    ]);

    expect(Object.fromEntries(bound)).toEqual({
      weather_data: "resource-current",
    });
  });
});
