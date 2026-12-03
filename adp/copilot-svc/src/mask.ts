/**
 * 敏感数据脱敏：样例值在发给大模型之前先做规则脱敏。
 *
 * 只处理「值」不处理结构：表名、列名、注释保留原样，避免破坏本体语义；
 * 手机号、身份证、邮箱、地址、姓名、密钥等按列名与值模式识别后掩码。
 */

export type MaskingStats = {
  /** 被脱敏的列数。 */
  columns: number;
  /** 被脱敏的样例值数量。 */
  values: number;
};

type ColumnKind = "phone" | "idcard" | "email" | "address" | "person" | "secret" | "bankcard";

const COLUMN_PATTERNS: { kind: ColumnKind; pattern: RegExp }[] = [
  { kind: "idcard", pattern: /(id[_-]?card|idcard|身份证|证件号|passport|护照|ssn|social[_-]?security)/i },
  { kind: "phone", pattern: /(phone|mobile|cellphone|telephone|tel[_-]?no|手机|电话|联系方式)/i },
  { kind: "email", pattern: /(e[_-]?mail|email|邮箱|邮件地址)/i },
  { kind: "bankcard", pattern: /(bank[_-]?card|card[_-]?no|银行卡|卡号|账号|account[_-]?no)/i },
  { kind: "address", pattern: /(address|addr|地址|住址|所在地|通讯地址)/i },
  { kind: "person", pattern: /(person[_-]?name|contact[_-]?name|full[_-]?name|real[_-]?name|姓名|联系人|负责人姓名)/i },
  { kind: "secret", pattern: /(password|passwd|pwd|secret|token|api[_-]?key|密级|密钥|口令)/i },
];

/** 按列名判断属于哪类敏感数据。 */
export function classifySensitiveColumn(columnName: string): ColumnKind | null {
  const name = columnName ?? "";
  if (!name) {
    return null;
  }
  for (const item of COLUMN_PATTERNS) {
    if (item.pattern.test(name)) {
      return item.kind;
    }
  }
  return null;
}

function keepEdges(value: string, head: number, tail: number): string {
  if (value.length <= head + tail) {
    return "*".repeat(Math.max(3, value.length));
  }
  return `${value.slice(0, head)}${"*".repeat(Math.max(4, value.length - head - tail))}${value.slice(-tail)}`;
}

/** 按敏感类型掩码单个值；空值原样返回。 */
export function maskValue(kind: ColumnKind, raw: string): string {
  const value = (raw ?? "").trim();
  if (!value) {
    return raw;
  }
  switch (kind) {
    case "phone":
      return keepEdges(value.replace(/\s+/g, ""), 3, 4);
    case "idcard":
      return keepEdges(value, 4, 4);
    case "bankcard":
      return keepEdges(value.replace(/\s+/g, ""), 4, 4);
    case "email": {
      const at = value.indexOf("@");
      if (at <= 0) {
        return "***";
      }
      return `${value.slice(0, 1)}***${value.slice(at)}`;
    }
    case "person":
      return value.length <= 1 ? "*" : `${value.slice(0, 1)}${"*".repeat(Math.max(1, value.length - 1))}`;
    case "address":
    case "secret":
    default:
      return "***";
  }
}

/** 值模式兜底：即使列名没命中，明显的手机号/邮箱/身份证也会被掩码。 */
export function maskObviousValue(value: string): string {
  const text = value ?? "";
  const idcard = /\b\d{17}[\dXx]\b/g;
  const phone = /\b1[3-9]\d{9}\b/g;
  const email = /\b[\w.+-]+@[\w-]+\.[\w.]+\b/g;
  return text.replace(idcard, (hit) => keepEdges(hit, 4, 4)).replace(phone, (hit) => keepEdges(hit, 3, 4)).replace(email, (hit) => {
    const at = hit.indexOf("@");
    return `${hit.slice(0, 1)}***${hit.slice(at)}`;
  });
}

export type MaskableSchema = {
  tables: {
    name: string;
    columns: { name: string }[];
    samples?: string[][];
  }[];
};

/** 对结构里的样例值逐列脱敏；返回新对象与统计。 */
export function maskSchemaSamples<T extends MaskableSchema>(schema: T): { schema: T; stats: MaskingStats } {
  const kinds = new Map<string, ColumnKind | null>();
  let columns = 0;
  let values = 0;

  const tables = schema.tables.map((table) => {
    const columnKinds = table.columns.map((column) => {
      const key = `${table.name}.${column.name}`;
      if (!kinds.has(key)) {
        kinds.set(key, classifySensitiveColumn(column.name));
      }
      return kinds.get(key) ?? null;
    });
    const sensitiveCount = columnKinds.filter(Boolean).length;
    columns += sensitiveCount;
    const samples = table.samples?.map((row) =>
      row.map((cell, index) => {
        const kind = columnKinds[index] ?? null;
        if (kind) {
          values += 1;
          return maskValue(kind, cell);
        }
        return maskObviousValue(cell);
      }),
    );
    return { ...table, samples };
  });

  return { schema: { ...schema, tables }, stats: { columns, values } };
}

/** 对文本中的明显敏感值做掩码（用于上传文件/粘贴文本的正文）。 */
export function maskSensitiveText(text: string): { text: string; values: number } {
  let values = 0;
  const withId = text.replace(/\b\d{17}[\dXx]\b/g, (hit) => {
    values += 1;
    return keepEdges(hit, 4, 4);
  });
  const withPhone = withId.replace(/\b1[3-9]\d{9}\b/g, (hit) => {
    values += 1;
    return keepEdges(hit, 3, 4);
  });
  const withEmail = withPhone.replace(/\b[\w.+-]+@[\w-]+\.[\w.]+\b/g, (hit) => {
    values += 1;
    const at = hit.indexOf("@");
    return `${hit.slice(0, 1)}***${hit.slice(at)}`;
  });
  return { text: withEmail, values };
}
