import { describe, expect, it } from "vitest";

import { inferIrBindings } from "../bind-datasource.js";
import { extractTables } from "../extract.js";
import type { OntologyIr } from "../types/ir.js";

describe("CSV table binding", () => {
  it("keeps distinct CSV file names so each object gets its own primary key", async () => {
    const tables = [
      ...(await extractTables(
        "orders.csv",
        Buffer.from(
          "order_id,status\nORDER-1,new\nORDER-2,done\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "shipments.csv",
        Buffer.from(
          "shipment_no,order_no,status\nSHIP-1,ORDER-1,new\nSHIP-2,ORDER-2,done\n",
          "utf8",
        ),
      )),
    ];
    expect(tables.map((table) => table.name)).toEqual(["orders", "shipments"]);

    const ir: OntologyIr = {
      networkId: "orders",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "order",
          primaryKey: "id",
          properties: [
            { name: "id", displayName: "id", type: "string" },
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "status", displayName: "status", type: "string" },
          ],
        },
        {
          id: "shipment",
          name: "shipment",
          primaryKey: "id",
          properties: [
            { name: "shipment_no", displayName: "shipment_no", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
            { name: "status", displayName: "status", type: "string" },
          ],
        },
      ],
      relations: [],
    };

    const result = inferIrBindings(ir, tables);

    expect(
      result.ir.objectTypes.find((object) => object.id === "order")?.primaryKey,
    ).toBe("order_id");
    expect(
      result.ir.objectTypes
        .find((object) => object.id === "order")
        ?.properties.find((property) => property.name === "id")?.mappedField,
    ).toBeUndefined();
    expect(
      result.ir.objectTypes.find((object) => object.id === "shipment")?.primaryKey,
    ).toBe("shipment_no");
  });

  it("adds an object and foreign-key relations for an unbound detail table", async () => {
    const tables = [
      ...(await extractTables(
        "orders.csv",
        Buffer.from("order_id,status\nORDER-1,new\nORDER-2,done\n", "utf8"),
      )),
      ...(await extractTables(
        "products.csv",
        Buffer.from("product_id,status\nPRODUCT-1,active\nPRODUCT-2,active\n", "utf8"),
      )),
      ...(await extractTables(
        "order_lines.csv",
        Buffer.from(
          "order_line_id,order_id,product_id,quantity\nLINE-1,ORDER-1,PRODUCT-1,1\nLINE-2,ORDER-2,PRODUCT-2,2\n",
          "utf8",
        ),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "orders",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "order",
          primaryKey: "order_id",
          properties: [
            { name: "id", displayName: "id", type: "string" },
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "status", displayName: "status", type: "string" },
            { name: "order_line_id", displayName: "order_line_id", type: "string" },
            { name: "product_id", displayName: "product_id", type: "string" },
            { name: "quantity", displayName: "quantity", type: "number" },
          ],
        },
        {
          id: "product",
          name: "product",
          primaryKey: "product_id",
          properties: [
            { name: "id", displayName: "id", type: "string" },
            { name: "product_id", displayName: "product_id", type: "string" },
            { name: "status", displayName: "status", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "order_product_spurious",
          name: "包含商品",
          source: "order",
          target: "product",
          mapping: [{ sourceProperty: "product_id", targetProperty: "product_id" }],
        },
      ],
    };

    const result = inferIrBindings(ir, tables);

    const line = result.ir.objectTypes.find((object) => object.id === "order_line");
    expect(line).toMatchObject({
      primaryKey: "order_line_id",
      sourceTable: "order_lines",
    });
    expect(line?.properties.map((property) => property.name)).toEqual([
      "order_line_id",
      "order_id",
      "product_id",
      "quantity",
    ]);
    expect(result.stats.objects).toBe(3);
    expect(
      result.ir.objectTypes
        .find((object) => object.id === "order")
        ?.properties.map((property) => property.name),
    ).toEqual(["id", "order_id", "status"]);
    expect(
      result.ir.relations
        .filter((relation) => relation.source === "order_line")
        .map((relation) => relation.target)
        .sort(),
    ).toEqual(["order", "product"]);
    expect(
      result.ir.relations.find(
        (relation) =>
          relation.source === "order_line" && relation.target === "order",
      )?.mapping,
    ).toEqual([{ sourceProperty: "order_id", targetProperty: "order_id" }]);
    expect(
      result.ir.relations.find(
        (relation) =>
          relation.source === "order_line" && relation.target === "product",
      )?.mapping,
    ).toEqual([{ sourceProperty: "product_id", targetProperty: "product_id" }]);
    expect(
      result.ir.relations.some(
        (relation) => relation.source === "order" && relation.target === "product",
      ),
    ).toBe(false);

    const withModelShortcut = {
      ...result.ir,
      relations: [
        ...result.ir.relations,
        {
          id: "model_shortcut",
          name: "包含商品",
          source: "order",
          target: "product",
        },
      ],
    };
    const cleaned = inferIrBindings(withModelShortcut, tables);
    expect(
      cleaned.ir.relations.some(
        (relation) => relation.source === "order" && relation.target === "product",
      ),
    ).toBe(false);
  });

  it("retargets an unmapped relation to the object matched by its foreign key", async () => {
    const tables = [
      ...(await extractTables(
        "inspection_plan.csv",
        Buffer.from(
          "plan_id,equipment_id,planned_date\nPLAN-1,EQ-1,2026-03-01\nPLAN-2,EQ-2,2026-03-02\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "equipment.csv",
        Buffer.from(
          "equipment_id,equipment_name\nEQ-1,主泵\nEQ-2,空压机\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "equipment_defect.csv",
        Buffer.from(
          "defect_id,equipment_id,description\nDEF-1,EQ-1,压力波动\nDEF-2,EQ-2,皮带磨损\n",
          "utf8",
        ),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "inspection",
      networkName: "设备巡检",
      objectTypes: [
        {
          id: "inspection_plan",
          name: "巡检计划",
          primaryKey: "plan_id",
          properties: [
            { name: "plan_id", displayName: "plan_id", type: "string" },
            { name: "equipment_id", displayName: "equipment_id", type: "string" },
            { name: "planned_date", displayName: "planned_date", type: "datetime" },
          ],
        },
        {
          id: "equipment",
          name: "设备",
          primaryKey: "equipment_id",
          properties: [
            { name: "equipment_id", displayName: "equipment_id", type: "string" },
            { name: "equipment_name", displayName: "equipment_name", type: "string" },
          ],
        },
        {
          id: "equipment_defect",
          name: "设备缺陷",
          primaryKey: "defect_id",
          properties: [
            { name: "defect_id", displayName: "defect_id", type: "string" },
            { name: "equipment_id", displayName: "equipment_id", type: "string" },
            { name: "description", displayName: "description", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "plan_for_equipment",
          name: "针对设备",
          source: "inspection_plan",
          target: "equipment_defect",
        },
      ],
    };

    const result = inferIrBindings(ir, tables);
    const relation = result.ir.relations.find(
      (item) => item.id === "plan_for_equipment",
    );

    expect(relation).toMatchObject({
      source: "inspection_plan",
      target: "equipment",
      mapping: [
        {
          sourceProperty: "equipment_id",
          targetProperty: "equipment_id",
        },
      ],
    });
    expect(
      result.ir.relations.some(
        (item) =>
          item.source === "inspection_plan" &&
          item.target === "equipment_defect",
      ),
    ).toBe(false);
  });

  it("adds a foreign-key relation when all objects were already modeled", async () => {
    const tables = [
      ...(await extractTables(
        "orders.csv",
        Buffer.from(
          "order_id,customer_id,status\nORDER-1,CUS-1,new\nORDER-2,CUS-2,done\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "customers.csv",
        Buffer.from("customer_id,customer_name\nCUS-1,张三\nCUS-2,李四\n", "utf8"),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "orders",
      networkName: "订单与客户",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          primaryKey: "order_id",
          properties: [
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "customer_id", displayName: "customer_id", type: "string" },
            { name: "status", displayName: "status", type: "string" },
          ],
        },
        {
          id: "customer",
          name: "客户",
          primaryKey: "customer_id",
          properties: [
            { name: "customer_id", displayName: "customer_id", type: "string" },
            { name: "customer_name", displayName: "customer_name", type: "string" },
          ],
        },
      ],
      relations: [],
    };

    const result = inferIrBindings(ir, tables);
    const relation = result.ir.relations.find(
      (item) => item.source === "order" && item.target === "customer",
    );

    expect(relation).toMatchObject({
      mapping: [
        {
          sourceProperty: "customer_id",
          targetProperty: "customer_id",
        },
      ],
    });
  });

  it("maps order numbers to the order's unique order_no instead of an order-line key", async () => {
    const tables = [
      ...(await extractTables(
        "order_line.csv",
        Buffer.from(
          "order_line_id,order_id,product_id\nOL001,ORD001,P001\nOL002,ORD001,P002\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "order.csv",
        Buffer.from(
          "order_id,order_no,customer_id\nORD001,SO20261216001,CUST001\nORD002,SO20261214001,CUST002\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "shipment.csv",
        Buffer.from(
          "shipment_no,order_no\nSHP001,SO20261216001\nSHP002,SO20261214001\n",
          "utf8",
        ),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "fulfillment",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          primaryKey: "order_id",
          properties: [
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
            { name: "customer_id", displayName: "customer_id", type: "string" },
          ],
        },
        {
          id: "order_line",
          name: "订单行",
          primaryKey: "order_line_id",
          properties: [
            { name: "order_line_id", displayName: "order_line_id", type: "string" },
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "product_id", displayName: "product_id", type: "string" },
          ],
        },
        {
          id: "shipment",
          name: "物流运单",
          primaryKey: "shipment_no",
          properties: [
            { name: "shipment_no", displayName: "shipment_no", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "shipment_for_order",
          name: "履约订单",
          source: "shipment",
          target: "order_line",
        },
      ],
    };

    const result = inferIrBindings(ir, tables);
    const relation = result.ir.relations.find(
      (item) => item.id === "shipment_for_order",
    );

    expect(relation).toMatchObject({
      source: "shipment",
      target: "order",
      mapping: [
        {
          sourceProperty: "order_no",
          targetProperty: "order_no",
        },
      ],
    });
  });

  it("repairs an English object display name from its Chinese dataset table name", async () => {
    const tables = await extractTables(
      "电商订单最新_订单.csv",
      Buffer.from(
        "order_id,order_no\nORD001,SO20261216001\nORD002,SO20261214001\n",
        "utf8",
      ),
    );
    const ir: OntologyIr = {
      networkId: "fulfillment",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "order",
          primaryKey: "order_id",
          properties: [
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
          ],
        },
      ],
      relations: [],
    };

    const result = inferIrBindings(ir, tables);

    expect(result.ir.objectTypes[0]?.name).toBe("订单");
  });

  it("turns a child-to-parent containment relation into order contains order-line", async () => {
    const tables = [
      ...(await extractTables(
        "order.csv",
        Buffer.from(
          "order_id,order_no\nORD001,SO20261216001\nORD002,SO20261214001\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "order_line.csv",
        Buffer.from(
          "order_line_id,order_id,product_id\nOL001,ORD001,P001\nOL002,ORD001,P002\n",
          "utf8",
        ),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "fulfillment",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          primaryKey: "order_id",
          properties: [
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
          ],
        },
        {
          id: "order_line",
          name: "订单行",
          primaryKey: "order_line_id",
          properties: [
            { name: "order_line_id", displayName: "order_line_id", type: "string" },
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "product_id", displayName: "product_id", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "order_contains_line",
          name: "包含",
          source: "order_line",
          target: "order",
        },
      ],
    };

    const result = inferIrBindings(ir, tables);
    const relation = result.ir.relations.find((item) => item.id === "order_contains_line");

    expect(relation).toMatchObject({
      source: "order",
      target: "order_line",
      mapping: [
        {
          sourceProperty: "order_id",
          targetProperty: "order_id",
        },
      ],
    });
  });

  it("drops an unverifiable model relation between two bound tables", async () => {
    const tables = [
      ...(await extractTables(
        "order_line.csv",
        Buffer.from(
          "order_line_id,order_id,product_id\nOL001,ORD001,P001\nOL002,ORD002,P002\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "order.csv",
        Buffer.from(
          "order_id,order_no\nORD001,SO20261216001\nORD002,SO20261214001\n",
          "utf8",
        ),
      )),
      ...(await extractTables(
        "customer.csv",
        Buffer.from("customer_id,customer_name\nCUST001,张三\nCUST002,李四\n", "utf8"),
      )),
    ];
    const ir: OntologyIr = {
      networkId: "fulfillment",
      networkName: "订单履约",
      objectTypes: [
        {
          id: "order",
          name: "订单",
          primaryKey: "order_id",
          properties: [
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "order_no", displayName: "order_no", type: "string" },
          ],
        },
        {
          id: "order_line",
          name: "订单行",
          primaryKey: "order_line_id",
          properties: [
            { name: "order_line_id", displayName: "order_line_id", type: "string" },
            { name: "order_id", displayName: "order_id", type: "string" },
            { name: "product_id", displayName: "product_id", type: "string" },
          ],
        },
        {
          id: "customer",
          name: "客户",
          primaryKey: "customer_id",
          properties: [
            { name: "customer_id", displayName: "customer_id", type: "string" },
            { name: "customer_name", displayName: "customer_name", type: "string" },
          ],
        },
      ],
      relations: [
        {
          id: "line_to_order",
          name: "关联",
          source: "order_line",
          target: "order",
        },
        {
          id: "customer_to_line_spurious",
          name: "关联",
          source: "customer",
          target: "order_line",
        },
      ],
    };

    const result = inferIrBindings(ir, tables);

    expect(
      result.ir.relations.some((item) => item.id === "line_to_order"),
    ).toBe(true);
    expect(
      result.ir.relations.some(
        (item) => item.id === "customer_to_line_spurious",
      ),
    ).toBe(false);
  });
});
