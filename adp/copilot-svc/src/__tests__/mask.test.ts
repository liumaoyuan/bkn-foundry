import { describe, expect, it } from "vitest";

import { classifySensitiveColumn, maskSchemaSamples, maskSensitiveText, maskValue } from "../mask.js";

describe("mask", () => {
  it("classifies common sensitive column names", () => {
    expect(classifySensitiveColumn("id_card_no")).toBe("idcard");
    expect(classifySensitiveColumn("手机号")).toBe("phone");
    expect(classifySensitiveColumn("contact_email")).toBe("email");
    expect(classifySensitiveColumn("家庭住址")).toBe("address");
    expect(classifySensitiveColumn("姓名")).toBe("person");
    expect(classifySensitiveColumn("secret_key")).toBe("secret");
    expect(classifySensitiveColumn("device_code")).toBeNull();
  });

  it("masks values by kind", () => {
    expect(maskValue("phone", "13812345678")).toBe("138****5678");
    expect(maskValue("email", "zhang.san@example.com")).toBe("z***@example.com");
    expect(maskValue("idcard", "110101199001011234")).toBe("1101**********1234");
    expect(maskValue("person", "张三")).toBe("张*");
    expect(maskValue("address", "北京市海淀区中关村大街1号")).toBe("***");
  });

  it("masks schema samples and counts touched columns/values", () => {
    const masked = maskSchemaSamples({
      dialect: "mysql",
      hasComments: false,
      tables: [
        {
          name: "t_user",
          columns: [
            { name: "phone", type: "varchar(32)", nullable: true },
            { name: "device_code", type: "varchar(32)", nullable: true },
          ],
          foreignKeys: [],
          samples: [
            ["13812345678", "EQ-001"],
            ["13900001111", "EQ-002"],
          ],
        },
      ],
    });
    expect(masked.schema.tables[0]?.samples?.[0]).toEqual(["138****5678", "EQ-001"]);
    expect(masked.stats.columns).toBe(1);
    expect(masked.stats.values).toBe(2);
  });

  it("masks obvious values in free text", () => {
    const text = "联系人手机 13812345678，身份证 110101199001011234，邮箱 a.b@c.com。";
    const result = maskSensitiveText(text);
    expect(result.text).toBe("联系人手机 138****5678，身份证 1101**********1234，邮箱 a***@c.com。");
    expect(result.values).toBe(3);
  });

  it("keeps plain text untouched", () => {
    const result = maskSensitiveText("设备编号 EQ-001，安装位置 一号车间。");
    expect(result.text).toBe("设备编号 EQ-001，安装位置 一号车间。");
    expect(result.values).toBe(0);
  });
});
