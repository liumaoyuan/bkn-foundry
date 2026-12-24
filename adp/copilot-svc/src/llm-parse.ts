/**
 * 模型输出的容错解析：不同厂商（DeepSeek / Qwen / 内网兼容实现）在
 * JSON 输出、分隔符、代码块围栏上的习惯差异很大，这里做统一兜底。
 */

const OPS_MARKERS = ["@@CHANGES@@", "@@CHANGES", "@@变更@@", "@@OPS@@"];

export type CopilotClarificationOption = {
  label: string;
  description?: string;
  recommended?: boolean;
};

export type CopilotClarification = {
  id?: string;
  question: string;
  description?: string;
  options: CopilotClarificationOption[];
};

export type ParsedOpsPayload = {
  ops?: unknown[];
  ir?: unknown;
  clarifications?: CopilotClarification[];
};

function clipText(value: unknown, maxLength: number): string {
  return typeof value === "string" ? value.trim().slice(0, maxLength) : "";
}

function normalizeClarificationOption(value: unknown): CopilotClarificationOption | null {
  if (typeof value === "string") {
    const label = clipText(value, 120);
    return label ? { label } : null;
  }
  if (!value || typeof value !== "object") {
    return null;
  }
  const record = value as Record<string, unknown>;
  const label = clipText(record.label ?? record.title ?? record.text ?? record.name, 120);
  if (!label) {
    return null;
  }
  const description = clipText(record.description ?? record.detail ?? record.hint, 300);
  const recommended =
    record.recommended === true || record.isRecommended === true || record.default === true;
  return {
    label,
    ...(description ? { description } : {}),
    ...(recommended ? { recommended: true } : {}),
  };
}

/** 把模型返回的待确认问题整理为稳定的结构化选项。 */
export function normalizeClarifications(raw: unknown): CopilotClarification[] {
  const parsed = typeof raw === "string" ? parseFirstJson(raw) : raw;
  const source = Array.isArray(parsed)
    ? parsed
    : parsed && typeof parsed === "object"
      ? ((parsed as Record<string, unknown>).questions ??
        (parsed as Record<string, unknown>).items)
      : null;
  if (!Array.isArray(source)) {
    return [];
  }
  const clarifications: CopilotClarification[] = [];
  for (const item of source) {
    if (typeof item === "string") {
      const question = clipText(item, 300);
      if (question) {
        clarifications.push({ question, options: [] });
      }
      continue;
    }
    if (!item || typeof item !== "object") {
      continue;
    }
    const record = item as Record<string, unknown>;
    const question = clipText(
      record.question ?? record.prompt ?? record.title ?? record.text,
      300,
    );
    if (!question) {
      continue;
    }
    const id = clipText(record.id ?? record.key, 80);
    const description = clipText(record.description ?? record.reason ?? record.why, 500);
    const rawOptions = record.options ?? record.choices;
    const seenLabels = new Set<string>();
    const options: CopilotClarificationOption[] = [];
    if (Array.isArray(rawOptions)) {
      for (const rawOption of rawOptions) {
        const option = normalizeClarificationOption(rawOption);
        if (!option || seenLabels.has(option.label)) {
          continue;
        }
        seenLabels.add(option.label);
        options.push(option);
        if (options.length >= 6) {
          break;
        }
      }
    }
    clarifications.push({
      ...(id ? { id } : {}),
      question,
      ...(description ? { description } : {}),
      options,
    });
    if (clarifications.length >= 5) {
      break;
    }
  }
  return clarifications;
}

/** 去掉 Markdown 代码围栏（```json / ```）。 */
export function stripCodeFences(text: string): string {
  return (text ?? "")
    .replace(/```[a-zA-Z]*\s*\n?/g, "")
    .replace(/```/g, "")
    .trim();
}

/** 把中英文引号/冒号/逗号等在字符串外的符号统一成 JSON 允许的 ASCII 符号。 */
export function normalizeJsonPunctuation(text: string): string {
  let out = "";
  let inString = false;
  let escaped = false;
  for (const char of text) {
    if (inString) {
      if (escaped) {
        escaped = false;
        out += char;
        continue;
      }
      if (char === "\\") {
        escaped = true;
        out += char;
        continue;
      }
      if (char === '"' || char === "\u201d") {
        inString = false;
        out += '"';
        continue;
      }
      out += char;
      continue;
    }
    if (char === '"') {
      inString = true;
      out += char;
      continue;
    }
    if (char === "\u201c" || char === "\u201d") {
      inString = true;
      out += '"';
      continue;
    }
    if (char === "\uff1a") {
      out += ":";
      continue;
    }
    if (char === "\uff0c") {
      out += ",";
      continue;
    }
    out += char;
  }
  return out;
}

/** 去掉对象/数组结尾多余的逗号。 */
export function removeTrailingCommas(text: string): string {
  return text.replace(/,\s*([}\]])/g, "$1");
}

function tryParse(candidate: string): unknown | null {
  const attempts = [
    candidate,
    normalizeJsonPunctuation(candidate),
    removeTrailingCommas(candidate),
    removeTrailingCommas(normalizeJsonPunctuation(candidate)),
  ];
  for (const attempt of attempts) {
    try {
      return JSON.parse(attempt) as unknown;
    } catch {
      // 继续尝试下一种修复
    }
  }
  return null;
}

/** 从任意文本里取出第一个能解析的 JSON 对象/数组（按括号配对扫描，跳过字符串）。 */
export function parseFirstJson(text: string): unknown | null {
  const source = stripCodeFences(text);
  if (!source) {
    return null;
  }
  const whole = tryParse(source.trim());
  if (whole !== null) {
    return whole;
  }
  const starts: number[] = [];
  for (let index = 0; index < source.length; index += 1) {
    if (source[index] === "{" || source[index] === "[") {
      starts.push(index);
    }
  }
  for (const start of starts) {
    const open = source[start];
    const close = open === "{" ? "}" : "]";
    let depth = 0;
    let inString = false;
    let escaped = false;
    for (let index = start; index < source.length; index += 1) {
      const char = source[index];
      if (inString) {
        if (escaped) {
          escaped = false;
        } else if (char === "\\") {
          escaped = true;
        } else if (char === '"') {
          inString = false;
        }
        continue;
      }
      if (char === '"') {
        inString = true;
        continue;
      }
      if (char === open) {
        depth += 1;
      } else if (char === close) {
        depth -= 1;
        if (depth === 0) {
          const parsed = tryParse(source.slice(start, index + 1));
          if (parsed !== null) {
            return parsed;
          }
          break;
        }
      }
    }
  }
  return null;
}

export type ChangesPayload = {
  reply: string;
  payload: unknown | null;
};

/** 解析对话修改输出：文本回复 + 操作 JSON（容忍缺失/变体分隔符）。 */
export function parseChangesText(text: string): ChangesPayload {
  const raw = text ?? "";
  let markerIndex = -1;
  let marker = "";
  for (const candidate of OPS_MARKERS) {
    const index = raw.indexOf(candidate);
    if (index >= 0 && (markerIndex < 0 || index < markerIndex)) {
      markerIndex = index;
      marker = candidate;
    }
  }
  if (markerIndex >= 0) {
    let rest = raw.slice(markerIndex + marker.length);
    rest = rest.replace(/^[\s@:：]+/, "");
    return {
      reply: raw.slice(0, markerIndex).trim(),
      payload: parseFirstJson(rest),
    };
  }
  // 没有分隔符：尝试把整段里的 JSON 当作操作载荷（多数模型会把 JSON 放最后）。
  const payload = parseFirstJson(raw);
  if (
    payload &&
    typeof payload === "object" &&
    !Array.isArray(payload) &&
    ["ops", "operations", "changes", "ir", "clarifications", "questions"].some(
      (key) => key in (payload as Record<string, unknown>),
    )
  ) {
    const asRecord = payload as Record<string, unknown>;
    const firstBrace = raw.indexOf("{");
    const reply = firstBrace > 0 ? raw.slice(0, firstBrace).trim() : "";
    return { reply, payload: asRecord };
  }
  return { reply: raw.trim(), payload: null };
}

/** 从操作载荷里取出 ops / ir / clarifications，兼容数组与对象两种形态。 */
export function parseOpsPayload(payload: unknown): ParsedOpsPayload {
  if (typeof payload === "string") {
    return parseOpsPayload(parseFirstJson(payload));
  }
  if (!payload) {
    return {};
  }
  if (Array.isArray(payload)) {
    return { ops: payload };
  }
  if (typeof payload !== "object") {
    return {};
  }
  const record = payload as Record<string, unknown>;
  const rawOps = record.ops ?? record.operations ?? record.changes;
  const ops = Array.isArray(rawOps)
    ? rawOps
        .map((item) => {
          if (typeof item === "string") {
            return parseFirstJson(item) ?? item;
          }
          return item;
        })
        .filter((item): item is unknown => item !== null && item !== undefined)
    : undefined;
  const clarifications = normalizeClarifications(record.clarifications ?? record.questions);
  return {
    ops,
    ir: record.ir,
    ...(clarifications.length > 0 ? { clarifications } : {}),
  };
}
