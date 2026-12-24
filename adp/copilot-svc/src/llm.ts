/**
 * 大模型调用：支持两种模式——
 * 1) manual：自带 OpenAI 兼容接口（/chat/completions）；
 * 2) platform：转发到「九格多源本体构建系统 → 模型管理」里已配置的模型（需用户 token）。
 * 配置来源见 settings.ts（本地文件 > 环境变量）。
 */
import { readEnvSettings, resolveSettings, type ModelSettings } from "./settings.js";
import {
  parseChangesText,
  parseFirstJson,
  parseOpsPayload,
  type CopilotClarification,
} from "./llm-parse.js";
import { chatViaPlatform } from "./platform-model.js";

export type LlmConfig = {
  baseUrl: string;
  apiKey: string;
  model: string;
};

/** 当前生效的模型设置（manual 或 platform）。 */
export function readModelSettings(): ModelSettings | null {
  return resolveSettings().settings;
}

/** 仅 manual 模式返回 OpenAI 兼容配置；平台模式返回 null，由调用方显式报错（不再静默切换直连模型）。 */
export function readLlmConfig(): LlmConfig | null {
  const settings = readModelSettings();
  if (!settings) {
    return null;
  }
  if (settings.mode === "manual" && settings.baseUrl && settings.model) {
    return { baseUrl: settings.baseUrl, apiKey: settings.apiKey ?? "", model: settings.model };
  }
  return null;
}

/** 平台模式返回平台模型 id。 */
export function readPlatformModelId(): string | null {
  const settings = readModelSettings();
  if (!settings || settings.mode !== "platform" || !settings.platformModel) {
    return null;
  }
  return settings.platformModel;
}

export function isLlmConfigured(): boolean {
  return readModelSettings() !== null;
}

/** 兼容模式：内网模型（Qwen 等）上下文与格式遵从度有限时开启（COPILOT_LLM_COMPAT=1）。 */
export function isCompatMode(): boolean {
  const value = (process.env.COPILOT_LLM_COMPAT ?? "").trim().toLowerCase();
  return value === "1" || value === "true" || value === "yes";
}

/** 兼容模式下把输入压到 3 万字符，留出输出空间。 */
function clipInput(text: string, limit: number): string {
  const effective = isCompatMode() ? Math.min(limit, 30_000) : limit;
  return text.slice(0, effective);
}

/** 兼容模式下在系统提示词末尾追加更严格的格式要求。 */
function compatNote(): string {
  return isCompatMode()
    ? "\n\n（兼容模式）只输出要求的 JSON；不要 Markdown 代码块、不要任何解释文字、不要前后缀。"
    : "";
}

const EXTRACT_SYSTEM_PROMPT = `你是本体建模助手。根据用户提供的业务文档，抽取知识网络本体。
只输出 JSON（不要解释文字），结构如下：
{
  "networkId": "英文小写下划线",
  "networkName": "中文名",
  "description": "一句话说明",
  "objectTypes": [
    {
      "id": "英文小写下划线",
      "name": "中文名",
      "description": "一句话说明",
      "properties": [
        { "name": "英文小写下划线", "displayName": "中文名", "type": "string|integer|number|boolean|datetime", "description": "说明" }
      ]
    }
  ],
  "relations": [
    { "id": "英文小写下划线", "name": "中文关系名", "source": "对象id", "target": "对象id", "description": "说明" }
  ],
  "riskTypes": [
    { "id": "risk_x", "name": "中文名", "description": "说明", "policies": ["管控策略1", "管控策略2"] }
  ],
  "conceptGroups": [
    { "id": "cg_x", "name": "中文名", "objectTypes": ["对象id"] }
  ]
}
要求：
1. 对象 3-12 个；每个对象 3-10 个属性。系统会自动生成实例标识，输入材料没有通用 id 字段时不要虚构 id 属性。
2. 对象粒度：只输出可以直接落地的**业务对象类型**（业务名词，2-6 个字，如「客户」「订单」「设备」）；不要输出抽象基类或元模型层（如「业务实体」「基础对象」「规则条件」「输入参数」「处理模型」），文档里的分类层级、继承关系不要变成对象。
2.1 属性边界：文档里描述某个对象「包含 / 具有 / 记录」的字段（等级、联系方式、历史信息、状态、时间、数量、编号、位置等）一律写成该对象的属性，不要拆成独立对象。判断标准：有独立业务标识、需要被单独维护并在多处引用的才是对象；只是挂在某个对象下描述其特征的，都是属性。
2.2 名词后缀：以「记录 / 信息 / 明细 / 历史 / 日志 / 档案」结尾的名词默认作为父对象的一组属性或一段描述，不要单独建对象（例如「客户的历史联系信息」应作为客户属性；只有当文档明确给出它自己的编号、状态流转和生命周期时，才升级为对象）。
3. 关系只连接已定义对象，且必须给出 source 与 target（对象 id）。
4. 关系命名规范：只写关系本身，不要把端点对象名重复写进关系名（如应写「包含」「存放于」「发生于」，不要写「订单包含订单行」「存放商品」）；名称用 2-6 个汉字的动词短语，方向为主语→动词→宾语；同一对对象不要输出多条同义关系；不要用「关联」「对应」这类无信息量的词除非确实描述不清。
5. 风险类型（riskTypes）1-3 个：描述这类业务最容易出的风险（如「工单超期未关闭」），policies 写 2-4 条可执行的管控策略（审批、阈值、升级、审计），不要写空泛口号。
6. 不要生成行动类型（actionTypes）；行动由平台规则与动作模块单独维护。`;

const TABULAR_EXTRACT_RULES = `

数据表补充要求：
- 每张独立数据表通常对应一个业务对象；带有独立业务编号的明细表（如订单行）也必须单独建模，不得并入主表。
- 每个对象只保留自己的字段，不得把其他对象的字段并入主表。
- 主键使用该对象自己的业务编号，不要把关联对象的外键当主键。
- 输入数据表没有通用 id 列时不要虚构 id 属性。`;

export function buildExtractSystemPrompt(
  options: { tabular?: boolean } = {},
): string {
  return `${EXTRACT_SYSTEM_PROMPT}${options.tabular ? TABULAR_EXTRACT_RULES : ""}${compatNote()}`;
}

const CHAT_SYSTEM_PROMPT = `你是「九格多源本体构建系统」里的本体建模助手，正在与用户对话式修改一个「知识网络本体草案」。

称呼要求（必须遵守）：回答里一律称本系统为「九格多源本体构建系统」；不要出现 OpenBKN、BKN、bkn 字样；需要提到导出文件时说「本体定义包」，不要提命令行工具名。

规则：
1. 先用中文写 2–5 条要点回复用户：做了什么、影响了几条关系、还有几项需要确认；不要空泛地说「已完成」。
2. 如果需要用户在多个业务方案中做决定，正文只概括「有几项需要确认」，不要把多个问题和备选答案堆成长段文字；把问题写入 clarifications，由界面用选择卡片展示。
3. 然后用单独一行输出标记 @@CHANGES@@，紧接着输出一个 JSON 对象 {"ops":[...],"clarifications":[...]}。ops 是**要执行的原子操作列表**，系统会按顺序真实执行：
   - 新增对象：{"op":"add_object","name":"装备","description":"...","properties":[{"name":"id","displayName":"编号","type":"string"}]}
   - 删除对象：{"op":"remove_object","id":"equipment"} 或 {"op":"remove_object","name":"装备"}
   - 对象改名：{"op":"rename_object","id":"equipment","newName":"武器装备"}
   - 新增关系：{"op":"add_relation","source":"客户","target":"订单","name":"提交订单"}
   - 删除关系：{"op":"remove_relation","name":"部署于"} 或 {"op":"remove_relation","id":"equipment_missile_site"}
   - 新增行动：{"op":"add_action","name":"创建工单","actionType":"add","boundObject":"维修工单","description":"故障确认后创建工单","riskLevel":"medium","requiresApproval":false}
   - 修改行动：{"op":"update_action","name":"派工","actionType":"modify","riskLevel":"high","requiresApproval":true}
   - 删除行动：{"op":"remove_action","name":"派工"}
   - 新增风险：{"op":"add_risk","name":"工单超期未关闭","description":"工单超过 24 小时未闭环","policies":["超过24小时升级班组长","超过48小时通报设备主管"]}
   - 修改风险：{"op":"update_risk","name":"工单超期未关闭","policies":["超过12小时提醒","超过24小时升级"]}
   - 删除风险：{"op":"remove_risk","name":"工单超期未关闭"}
   - clarifications 每项格式：{"question":"业务人员能直接回答的问题","description":"为什么需要确认、会影响什么","options":[{"label":"方案名称","description":"选择后的结果","recommended":true},{"label":"另一个方案","description":"选择后的结果"}]}。每项给 2–4 个互斥且可直接理解的答案；只有一个推荐项时才标 "recommended":true，不要把「暂不处理」写进选项，界面会单独提供。
4. 删除/改名/修改时，对象、关系、行动、风险的 id 或 name 必须与「当前草案」里完全一致（行动看 name 或 id，风险看 name 或 id）；没有修改时 ops 输出空数组 []。
5. 不需要确认时，clarifications 输出空数组 []。
6. 用户回答确认卡片后，要按用户选择继续执行；已经确认过的内容不要重复追问。
7. 不要声称执行了 ops 里没有的变更；只输出上述格式，不要 Markdown 代码块。

示例：
好的，我建议新增「物流源」对象，并补充 2 条关系；有一项需要你确认，请在下方选择。
@@CHANGES@@
{"ops":[],"clarifications":[{"question":"「物流源」按哪种粒度建模？","description":"这会决定一个物流源对应多个运单，还是只对应一条线路。","options":[{"label":"承运商主体","description":"一个物流源可关联多个运单","recommended":true},{"label":"具体发货渠道或线路","description":"按渠道、线路表达更细粒度"}]}]}`;

type ChatWithDraftResult =
  | {
      ok: true;
      reply: string;
      ops?: unknown;
      ir?: unknown;
      clarifications?: CopilotClarification[];
    }
  | { ok: false; error: string };

type ChatCompletionPayload = {
  choices?: { message?: { content?: string } }[];
};

function extractJsonObject(content: string): unknown | null {
  return parseFirstJson(content);
}

/** 从模型文本里读出回复与操作（容忍分隔符缺失、围栏、全角标点）。 */
function readOps(text: string): {
  reply: string;
  ops?: unknown[];
  ir?: unknown;
  clarifications?: CopilotClarification[];
} {
  const parsed = parseChangesText(text);
  const payload = parseOpsPayload(parsed.payload);
  return {
    reply: parsed.reply,
    ops: payload.ops,
    ir: payload.ir,
    clarifications: payload.clarifications,
  };
}

async function postChatCompletion(
  config: LlmConfig,
  body: Record<string, unknown>,
  timeoutMs: number,
): Promise<{ ok: true; content: string } | { ok: false; error: string }> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(`${config.baseUrl}/chat/completions`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${config.apiKey}`,
      },
      body: JSON.stringify({ model: config.model, ...body }),
      signal: controller.signal,
    });

    if (!response.ok) {
      return { ok: false, error: `LLM HTTP ${response.status}` };
    }

    const payload = (await response.json()) as ChatCompletionPayload;
    return { ok: true, content: payload.choices?.[0]?.message?.content ?? "" };
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "LLM 调用失败" };
  } finally {
    clearTimeout(timer);
  }
}

/** 流式调用 OpenAI 兼容接口：逐块吐字，返回完整文本。 */
async function postChatCompletionStream(
  config: LlmConfig,
  body: Record<string, unknown>,
  timeoutMs: number,
  onDelta: (text: string) => void,
): Promise<{ ok: true; content: string } | { ok: false; error: string }> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(`${config.baseUrl}/chat/completions`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${config.apiKey}`,
      },
      body: JSON.stringify({ model: config.model, stream: true, ...body }),
      signal: controller.signal,
    });

    if (!response.ok || !response.body) {
      return { ok: false, error: `LLM HTTP ${response.status}` };
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let lineBuffer = "";
    let content = "";
    let finished = false;

    while (!finished) {
      const chunk = await reader.read();
      if (chunk.done) {
        break;
      }
      lineBuffer += decoder.decode(chunk.value, { stream: true });
      const lines = lineBuffer.split("\n");
      lineBuffer = lines.pop() ?? "";
      for (const rawLine of lines) {
        const line = rawLine.trim();
        if (!line.startsWith("data:")) {
          continue;
        }
        const payload = line.slice(5).trim();
        if (payload === "[DONE]") {
          finished = true;
          break;
        }
        try {
          const parsed = JSON.parse(payload) as {
            choices?: { delta?: { content?: string } }[];
          };
          const delta = parsed.choices?.[0]?.delta?.content;
          if (delta) {
            content += delta;
            onDelta(delta);
          }
        } catch {
          // 忽略心跳/非 JSON 行
        }
      }
    }

    return { ok: true, content };
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "LLM 调用失败" };
  } finally {
    clearTimeout(timer);
  }
}

const OPS_MARKER = "@@CHANGES@@";

/** 模型没输出操作时，追加一条纠正消息再试一次（只重试一次）。 */
function buildOpsRetryMessage(firstReply: string): { role: string; content: string } {
  return {
    role: "user",
    content: [
      "你上一次的回复缺少可执行的操作，无法修改草稿。请严格按格式重试一次：",
      "1) 先用一句话说明你将做什么；",
      `2) 另起一行输出 ${OPS_MARKER}；`,
      '3) 紧接着只输出 JSON 数组，每项形如 {"op":"update_object","objectId":"device","patch":{...}}。',
      "不要输出代码块、不要输出多余解释。",
      "",
      "上一次回复（仅供参考）：",
      firstReply.slice(0, 800),
    ].join("\n"),
  };
}

function hasOps(parsed: { ops?: unknown; ir?: unknown }): boolean {
  return (Array.isArray(parsed.ops) && parsed.ops.length > 0) || parsed.ir !== undefined;
}

function hasClarifications(parsed: { clarifications?: CopilotClarification[] }): boolean {
  return Array.isArray(parsed.clarifications) && parsed.clarifications.length > 0;
}

/** 重试一次：用纠错消息补问。 */
async function retryOpsOnce(
  config: LlmConfig,
  systemPrompt: string,
  history: { role: string; content: string }[],
  firstReply: string,
): Promise<{ ops?: unknown; ir?: unknown } | null> {
  const result = await postChatCompletion(
    config,
    {
      temperature: 0.1,
      messages: [
        { role: "system", content: systemPrompt },
        ...history,
        { role: "assistant", content: firstReply.slice(0, 2_000) },
        buildOpsRetryMessage(firstReply),
      ],
    },
    120_000,
  );
  if (!result.ok) {
    return null;
  }
  const parsed = readOps(result.content);
  return hasOps(parsed) ? { ops: parsed.ops, ir: parsed.ir } : null;
}


/**
 * 流式对话式修改草案。
 * 模型先正常说话（边生成边推给前端），说到 @@CHANGES@@ 后转到操作 JSON；
 * 文本部分实时可见，操作部分在结束时解析并交给服务端执行。
 */
export async function chatWithDraftStream(
  messages: { role: string; content: string }[],
  draft: unknown,
  onDelta: (text: string) => void,
): Promise<ChatWithDraftResult> {
  const config = readLlmConfig();
  if (!config) {
    return { ok: false, error: "未配置 LLM" };
  }

  const history = messages
    .slice(-8)
    .map((item) => ({
      role: item.role === "assistant" ? "assistant" : "user",
      content: String(item.content ?? "").slice(0, 4_000),
    }));
  const draftText = draft ? clipInput(JSON.stringify(draft), 60_000) : "（暂无草案）";

  let pending = "";
  let replyText = "";
  let opsBuffer = "";
  let markerSeen = false;
  const emit = (text: string) => {
    if (!text) {
      return;
    }
    replyText += text;
    onDelta(text);
  };

  const result = await postChatCompletionStream(
    config,
    {
      temperature: 0.3,
      messages: [
        { role: "system", content: `${CHAT_SYSTEM_PROMPT}${compatNote()}\n\n当前草案：\n${draftText}` },
        ...history,
      ],
    },
    180_000,
    (chunk) => {
      if (markerSeen) {
        opsBuffer += chunk;
        return;
      }
      pending += chunk;
      const index = pending.indexOf(OPS_MARKER);
      if (index >= 0) {
        emit(pending.slice(0, index).trimEnd());
        opsBuffer = pending.slice(index + OPS_MARKER.length);
        pending = "";
        markerSeen = true;
        return;
      }
      // 尾部可能是半个标记：留够长度，避免把 "@@CHAN" 吐给用户。
      const safeLength = Math.max(0, pending.length - OPS_MARKER.length);
      emit(pending.slice(0, safeLength));
      pending = pending.slice(safeLength);
    },
  );

  if (!result.ok) {
    return { ok: false, error: result.error };
  }

  if (!markerSeen) {
    emit(pending);
    // 模型没按格式输出：尝试从整段文本里兜底解析操作。
    const fallback = readOps(replyText);
    if (hasOps(fallback) || hasClarifications(fallback)) {
      return {
        ok: true,
        reply: fallback.reply || replyText.trim(),
        ops: fallback.ops,
        ir: fallback.ir,
        clarifications: fallback.clarifications,
      };
    }
    const retried = await retryOpsOnce(
      config,
      `${CHAT_SYSTEM_PROMPT}${compatNote()}\n\n当前草案：\n${draftText}`,
      history,
      replyText,
    );
    if (retried) {
      return { ok: true, reply: replyText.trim() || "已按要求更新草案。", ops: retried.ops, ir: retried.ir };
    }
    return { ok: true, reply: replyText.trim() };
  }

  const parsed = readOps(opsBuffer);
  if (!hasOps(parsed) && !hasClarifications(parsed)) {
    const retried = await retryOpsOnce(
      config,
      `${CHAT_SYSTEM_PROMPT}${compatNote()}\n\n当前草案：\n${draftText}`,
      history,
      replyText,
    );
    if (retried) {
      return { ok: true, reply: replyText.trim() || "已按要求更新草案。", ops: retried.ops, ir: retried.ir };
    }
  }
  return {
    ok: true,
    reply: replyText.trim(),
    ops: parsed.ops,
    ir: parsed.ir,
    clarifications: parsed.clarifications,
  };
}

const SCHEMA_SYSTEM_PROMPT = `你是本体建模助手。用户只提供数据库结构（表/列/主键/外键/注释），没有业务描述文档。
请根据表名、列名、注释、外键关系，推断业务本体。

只输出 JSON（不要解释文字、不要 Markdown 代码块），结构如下：
{
  "networkId": "英文小写下划线",
  "networkName": "中文名",
  "description": "一句话说明",
  "objectTypes": [
    {
      "id": "英文小写下划线",
      "name": "中文业务名（2-6 字）",
      "description": "一句话说明",
      "sourceTable": "对应数据库表名（必须来自输入的表名）",
      "confidence": "high|medium|low",
      "properties": [
        { "name": "英文小写下划线", "displayName": "中文名", "type": "string|integer|number|boolean|datetime", "mappedField": "对应数据库列名（必须来自输入的列名）", "description": "说明" }
      ]
    }
  ],
  "relations": [
    { "id": "英文小写下划线", "name": "中文动词短语（2-6 字）", "source": "对象id", "target": "对象id", "confidence": "high|medium|low", "mapping": [{ "sourceProperty": "源对象属性name", "targetProperty": "目标对象属性name" }] }
  ],
  "riskTypes": [
    { "id": "英文小写下划线", "name": "中文风险名（如「工单超时未关闭」）", "description": "一句话说明", "policies": ["可执行的管控策略，2-4 条"] }
  ],
  "questions": ["面向业务人员、可直接判断的确认问题，最多 5 条"]
}

规则：
1. 注释优先：表注释/列注释就是最可靠的业务语义，用它命名对象与属性。
2. 没有注释时按命名规范推断：t_/tb_/tbl_/dim_/fact_ 前缀去掉；*_id 是外键、*_code/*_no 是业务编号、is_*/status 是状态、*_at/*_time/*_date 是时间。
3. 外键关系直接转成关系类型：子表 → 父表，关系名只写关系本身，不带端点对象名（如「属于」「包含」「指派给」），mapping 写清楚源属性→目标属性（列名对应的属性 name）。有样例值时，目标列必须与源列真实值重合，不能只因字段名相似就连接。
4. 只输出真正的业务实体表；纯关联表（只有两个外键、没有其他业务列）不要单独建对象，而是用它表达多对多关系。
5. 置信度：有注释、命名清晰用 high；仅靠命名推断用 medium；表名语义不明或结构异常用 low。
6. questions 最多 5 条，必须使用业务人员能理解的中文，不出现数据库表名、字段英文名，也不使用“主键、外键、码表、关联表、枚举、降级”等技术术语。只问真正影响建模、且用户能直接判断的问题，例如「“快递员”应该单独作为一个业务对象，还是只作为运单上的一个信息？」「每条记录应该用哪个业务编号来区分？」
7. sourceTable / mappedField 必须是输入里真实存在的表名/列名，不要编造。
8. 风险类型（1-3 个）：从等级类列（level/severity/priority/级别/严重程度）、超时/逾期语义推断，如「高等级告警未及时处理」「工单超期未关闭」；policies 写 2-4 条可执行策略，不写空泛口号。若结构里完全没有状态/等级/时间语义，可以不输出该数组。
9. 不要生成行动类型（actionTypes）；行动由平台规则与动作模块单独维护。`;

/** 只有数据库结构时（无业务描述）抽取 IR。 */
export async function extractIrFromSchema(
  brief: string,
): Promise<{ raw: unknown } | { error: string }> {
  const config = readLlmConfig();
  if (!config) {
    return { error: "未配置 LLM" };
  }

  const result = await postChatCompletion(
    config,
    {
      temperature: 0.2,
      messages: [
        { role: "system", content: `${SCHEMA_SYSTEM_PROMPT}${compatNote()}` },
        { role: "user", content: clipInput(brief, 120_000) },
      ],
    },
    180_000,
  );

  if (!result.ok) {
    return { error: result.error };
  }

  const parsed = extractJsonObject(result.content);
  if (!parsed) {
    return { error: "LLM 未返回 JSON" };
  }
  return { raw: parsed };
}

/** 调用 OpenAI 兼容接口抽取 IR，失败返回 error。 */
export async function extractIrWithLlm(
  text: string,
  options: { tabular?: boolean } = {},
): Promise<{ raw: unknown } | { error: string }> {
  const config = readLlmConfig();
  if (!config) {
    return { error: "未配置 LLM" };
  }

  const result = await postChatCompletion(
    config,
    {
      temperature: 0.2,
      messages: [
        { role: "system", content: buildExtractSystemPrompt(options) },
        { role: "user", content: clipInput(text, 60_000) },
      ],
    },
    120_000,
  );

  if (!result.ok) {
    return { error: result.error };
  }

  const parsed = extractJsonObject(result.content);
  if (!parsed) {
    return { error: "LLM 未返回 JSON" };
  }
  return { raw: parsed };
}

/** 对话式修改草案：返回回答文本 + 要执行的操作（或完整 IR 兜底）。 */
export async function chatWithDraft(
  messages: { role: string; content: string }[],
  draft: unknown,
): Promise<ChatWithDraftResult> {
  const config = readLlmConfig();
  if (!config) {
    return { ok: false, error: "未配置 LLM" };
  }

  const history = messages
    .slice(-8)
    .map((item) => ({
      role: item.role === "assistant" ? "assistant" : "user",
      content: String(item.content ?? "").slice(0, 4_000),
    }));

  const draftText = draft ? JSON.stringify(draft).slice(0, 60_000) : "（暂无草案）";
  const result = await postChatCompletion(
    config,
    {
      temperature: 0.3,
      messages: [
        { role: "system", content: `${CHAT_SYSTEM_PROMPT}${compatNote()}\n\n当前草案：\n${draftText}` },
        ...history,
      ],
    },
    120_000,
  );

  if (!result.ok) {
    return { ok: false, error: result.error };
  }

  const parsed = readOps(result.content);
  if (!hasOps(parsed) && !hasClarifications(parsed)) {
    const retried = await retryOpsOnce(config, `${CHAT_SYSTEM_PROMPT}${compatNote()}\n\n当前草案：\n${draftText}`, history, result.content);
    if (retried) {
      return { ok: true, reply: parsed.reply.trim() || "已按要求更新草案。", ops: retried.ops, ir: retried.ir };
    }
  }
  const fallbackReply = hasOps(parsed)
    ? "已按要求更新草案。"
    : hasClarifications(parsed)
      ? "有几项需要你确认。"
      : "没有识别到需要修改的内容。";
  const reply = parsed.reply.trim() ? parsed.reply.trim() : fallbackReply;
  return {
    ok: true,
    reply,
    ops: parsed.ops,
    ir: parsed.ir,
    clarifications: parsed.clarifications,
  };
}

/** 测试连接：发一条最小请求，返回耗时。 */
export async function testLlmConnection(
  override?: Partial<LlmConfig>,
): Promise<{ ok: true; latencyMs: number } | { ok: false; error: string }> {
  const stored = readLlmConfig();
  const config: LlmConfig | null =
    override && override.baseUrl && override.model && override.apiKey
      ? { baseUrl: override.baseUrl.replace(/\/+$/, ""), model: override.model, apiKey: override.apiKey }
      : stored;
  if (!config) {
    return { ok: false, error: "未配置模型连接" };
  }

  const startedAt = Date.now();
  const result = await postChatCompletion(
    config,
    {
      temperature: 0,
      max_tokens: 8,
      messages: [{ role: "user", content: "只回复 ok" }],
    },
    20_000,
  );

  if (!result.ok) {
    return { ok: false, error: result.error };
  }
  return { ok: true, latencyMs: Date.now() - startedAt };
}

/** 平台模式：抽取 IR（非流式）。 */
export async function extractIrWithPlatform(
  token: string,
  model: string,
  modelId: string | undefined,
  text: string,
  options: { tabular?: boolean } = {},
): Promise<{ raw: unknown } | { error: string }> {
  try {
    const content = await chatViaPlatform(
      token,
      model,
      [
        { role: "system", content: buildExtractSystemPrompt(options) },
        { role: "user", content: text.slice(0, 60_000) },
      ],
      { modelId },
    );
    const parsed = extractJsonObject(content);
    if (!parsed) {
      return { error: "LLM 未返回 JSON" };
    }
    return { raw: parsed };
  } catch (error) {
    return { error: error instanceof Error ? error.message : "平台模型调用失败" };
  }
}

/** 平台模式：流式对话修改草案（与 manual 模式同样的 @@CHANGES@@ 协议）。 */
export async function chatWithDraftPlatformStream(
  token: string,
  model: string,
  modelId: string | undefined,
  messages: { role: string; content: string }[],
  draft: unknown,
  onDelta: (text: string) => void,
): Promise<ChatWithDraftResult> {
  const history = messages
    .slice(-8)
    .map((item) => ({
      role: item.role === "assistant" ? "assistant" : "user",
      content: String(item.content ?? "").slice(0, 4_000),
    }));
  const draftText = draft ? JSON.stringify(draft).slice(0, 60_000) : "（暂无草案）";

  let pending = "";
  let replyText = "";
  let opsBuffer = "";
  let markerSeen = false;
  const emit = (text: string) => {
    if (!text) {
      return;
    }
    replyText += text;
    onDelta(text);
  };

  try {
    await chatViaPlatform(
      token,
      model,
      [
        { role: "system" as const, content: `${CHAT_SYSTEM_PROMPT}\n\n当前草案：\n${draftText}` },
        ...history.map((item) => ({ role: item.role as "user" | "assistant", content: item.content })),
      ],
      {
        stream: true,
        modelId,
        onDelta: (chunk) => {
          if (markerSeen) {
            opsBuffer += chunk;
            return;
          }
          pending += chunk;
          const index = pending.indexOf(OPS_MARKER);
          if (index >= 0) {
            emit(pending.slice(0, index).trimEnd());
            opsBuffer = pending.slice(index + OPS_MARKER.length);
            pending = "";
            markerSeen = true;
            return;
          }
          const safeLength = Math.max(0, pending.length - OPS_MARKER.length);
          emit(pending.slice(0, safeLength));
          pending = pending.slice(safeLength);
        },
      },
    );
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "平台模型调用失败" };
  }

  if (!markerSeen) {
    emit(pending);
    const fallback = readOps(replyText);
    if (hasOps(fallback) || hasClarifications(fallback)) {
      return {
        ok: true,
        reply: fallback.reply || replyText.trim(),
        ops: fallback.ops,
        ir: fallback.ir,
        clarifications: fallback.clarifications,
      };
    }
    return { ok: true, reply: replyText.trim() };
  }

  const parsed = readOps(opsBuffer);
  return {
    ok: true,
    reply: replyText.trim(),
    ops: parsed.ops,
    ir: parsed.ir,
    clarifications: parsed.clarifications,
  };
}

/** 平台模式：测试连通性（发一条最小请求）。 */
export async function testPlatformConnection(
  token: string,
  model: string,
  modelId: string | undefined,
): Promise<{ ok: true; latencyMs: number } | { ok: false; error: string }> {
  const startedAt = Date.now();
  try {
    await chatViaPlatform(token, model, [{ role: "user", content: "ping" }], {
      modelId,
      timeoutMs: 30_000,
    });
    return { ok: true, latencyMs: Date.now() - startedAt };
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "平台模型调用失败" };
  }
}

const EXTRACT_CHUNK_SYSTEM_PROMPT = `你是本体建模助手。用户会分块提供一份业务文档（每块是一个片段），请只根据这一块的内容抽取本体片段。

只输出 JSON（不要解释文字），结构与单轮抽取一致：networkId（可省略）、networkName（可省略）、objectTypes[{id,name,description,properties[{name,displayName,type,description}]}]、relations[{id,name,source,target,description}]、riskTypes[]、conceptGroups[]。

硬性要求：
1. source 与 target 必须是**本块中给出或你本块内定义的**对象 id，禁止引用未出现的对象。
2. 如果用户消息里附带了「候选对象」清单，请优先按清单里的 id/名称对齐命名；清单里没有的新对象可以新增，但要在 description 里说明依据本块的哪句话。
3. 对象 id 用英文小写下划线，关系用「动词短语」，属性名用英文小写下划线。
4. 同一对象在块内只输出一次；不确定的信息宁可不输出，也不要编造。
5. 本块内容不足以判断时，输出 {"objectTypes":[],"relations":[]} 也可以接受。
6. 不要生成行动类型（actionTypes）；行动由平台规则与动作模块单独维护。`;

type ChunkCandidateInput = { id: string; label: string; aliases?: string[] };

function candidateBlock(candidates: ChunkCandidateInput[]): string {
  if (!candidates.length) return "";
  const lines = candidates
    .slice(0, 80)
    .map((candidate) => `- ${candidate.id}（${candidate.label}）`)
    .join("\n");
  return `\n\n候选对象（优先对齐，不要编造不存在的 id）：\n${lines}`;
}

/**
 * 分块抽取单块片段。手工模式（OpenAI 兼容接口）。
 */
export async function extractIrFromChunk(
  text: string,
  candidates: ChunkCandidateInput[],
): Promise<{ raw: unknown } | { error: string }> {
  const config = readLlmConfig();
  if (!config) return { error: "未配置 LLM" };
  const result = await postChatCompletion(
    config,
    {
      temperature: 0.2,
      messages: [
        { role: "system", content: `${EXTRACT_CHUNK_SYSTEM_PROMPT}${compatNote()}` },
        { role: "user", content: `${clipInput(text, 16_000)}${candidateBlock(candidates)}` },
      ],
    },
    90_000,
  );
  if (!result.ok) return { error: result.error };
  const parsed = extractJsonObject(result.content);
  if (!parsed) return { error: "LLM 未返回 JSON" };
  return { raw: parsed };
}

/** 分块抽取单块片段。平台模式。 */
export async function extractIrFromChunkPlatform(
  token: string,
  model: string,
  modelId: string | undefined,
  text: string,
  candidates: ChunkCandidateInput[],
): Promise<{ raw: unknown } | { error: string }> {
  try {
    const content = await chatViaPlatform(
      token,
      model,
      [
        { role: "system", content: EXTRACT_CHUNK_SYSTEM_PROMPT },
        { role: "user", content: `${clipInput(text, 16_000)}${candidateBlock(candidates)}` },
      ],
      { modelId },
    );
    const parsed = extractJsonObject(content);
    if (!parsed) return { error: "LLM 未返回 JSON" };
    return { raw: parsed };
  } catch (error) {
    return { error: error instanceof Error ? error.message : "平台模型调用失败" };
  }
}

const PROPOSE_CANDIDATES_SYSTEM_PROMPT = `你是本体建模助手。用户会给出一份业务文档的开头和结尾片段，请提出其中可能成为「对象类型」的业务实体名称，供后续分块抽取对齐命名。

只输出 JSON（不要解释文字）：{"objects":[{"name":"设备","aliases":["装备","机器"]}]}

要求：
1. 业务实体是名词性概念（设备、部件、故障、工单、人员、库房…），不要输出属性、字段、状态值或动作。
2. name 用文档里的业务原名（中文优先），aliases 放同一实体的其它叫法，最多 3 个。
3. 最多 30 个对象；信不过的宁可不输出。
4. 不要输出"数据表""日志""配置"这类技术表名，除非文档明确把它们当业务对象。`;

export type ProposedCandidate = { name: string; aliases?: string[] };

function parseProposedCandidates(content: string, max: number): ProposedCandidate[] {
  const parsed = extractJsonObject(content);
  const rawList =
    parsed && Array.isArray((parsed as { objects?: unknown }).objects)
      ? ((parsed as { objects: unknown[] }).objects as unknown[])
      : [];
  const result: ProposedCandidate[] = [];
  const seen = new Set<string>();
  for (const item of rawList) {
    if (!item || typeof item !== "object") continue;
    const record = item as { name?: unknown; aliases?: unknown };
    const name = typeof record.name === "string" ? record.name.trim() : "";
    if (!name) continue;
    const key = name.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    const aliases = Array.isArray(record.aliases)
      ? record.aliases
          .map((alias) => (typeof alias === "string" ? alias.trim() : ""))
          .filter((alias) => alias && alias.toLowerCase() !== key)
          .slice(0, 3)
      : [];
    result.push({ name, aliases });
    if (result.length >= max) break;
  }
  return result;
}

/** 用配置好的模型提出候选对象名称（手工模式）。 */
export async function proposeCandidateNames(
  text: string,
  max = 30,
): Promise<{ ok: true; candidates: ProposedCandidate[] } | { ok: false; error: string }> {
  const config = readLlmConfig();
  if (!config) return { ok: false, error: "未配置 LLM" };
  const result = await postChatCompletion(
    config,
    {
      temperature: 0.1,
      messages: [
        { role: "system", content: `${PROPOSE_CANDIDATES_SYSTEM_PROMPT}${compatNote()}` },
        { role: "user", content: `请从下面的文档片段中提出候选对象：\n\n${clipInput(text, 12_000)}` },
      ],
    },
    45_000,
  );
  if (!result.ok) return { ok: false, error: result.error };
  const candidates = parseProposedCandidates(result.content, max);
  if (!candidates.length) return { ok: false, error: "模型未提出候选对象" };
  return { ok: true, candidates };
}

/** 用平台模型提出候选对象名称。 */
export async function proposeCandidateNamesPlatform(
  token: string,
  model: string,
  modelId: string | undefined,
  text: string,
  max = 30,
): Promise<{ ok: true; candidates: ProposedCandidate[] } | { ok: false; error: string }> {
  try {
    const content = await chatViaPlatform(
      token,
      model,
      [
        { role: "system", content: PROPOSE_CANDIDATES_SYSTEM_PROMPT },
        { role: "user", content: `请从下面的文档片段中提出候选对象：\n\n${clipInput(text, 12_000)}` },
      ],
      { modelId },
    );
    const candidates = parseProposedCandidates(content, max);
    if (!candidates.length) return { ok: false, error: "模型未提出候选对象" };
    return { ok: true, candidates };
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "平台模型调用失败" };
  }
}
