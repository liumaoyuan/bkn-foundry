# 无 Agent 报文抽取结构化规则

无 Agent 抽取支持 JSON、YAML 结构化文档规则与适配器规则，不调用模型、MCP 或 Agent。规则必须符合对应 Schema，并在上传、预览和提交任务时分别校验。

未选择用户规则时使用平台默认规则。选择用户规则后，任务不会静默回退。

## 规则模式隔离

- 规则按 `rule_mode` 分为 `agent` 与 `no_agent` 两套规则库，页面、目录、接口和任务执行均按模式过滤。
- Agent 默认规则与无 Agent 默认规则分别版本化，不再共用一个 `default` 对象。
- 跨模式调用会被后端直接拒绝；同一条规则如需两边使用，必须通过“复制发布到另一模式”生成独立版本。
- 模板上传后不会自动生效，本次导入必须明确选择规则。
- 既有规则迁移规则：自然语言规则归入 `agent`；`structured-v1` 归入 `no_agent`；已确认的 `adapter-v1` 同时复制为两套独立规则。

## 详细模板包

每个文件类型与模式分别提供：

1. 带中文注释的 YAML/JSON 模板；
2. 字段说明；
3. JSON Schema；
4. 样例文件。

接口：

- `GET /api/report-graph/rules?mode=agent|no_agent`
- `GET /api/report-graph/rule-packages/{document|shooting_bulletin|annotated_image|spreadsheet_table|derivation}?mode=agent|no_agent&rule_format=yaml|json`
- `POST /api/report-graph/rules/{profile_id}/copy`

## 表格类型必须显式选择

CSV、XLSX、XLSM 或表格 ZIP 必须由用户明确选择：

- `shooting_bulletin`：进入射击公告专用适配器，可使用平台默认规则或自定义射击公告规则；
- `spreadsheet_table`：进入通用军事表格映射规则，无内置列映射时必须选择或生成映射规则。

未选择表格类型时后端拒绝提交，不隐式走射击公告。通用军事表格可通过
`POST /api/report-graph/rules/spreadsheet-mapping-draft` 根据表头和可视化列映射生成草稿，
预览确认后再保存复用。

## 执行模式

- `extend`：执行平台内置规则，再追加用户规则。
- `replace`：只执行用户规则，不执行平台内置业务抽取规则；解析、OCR、时间规范、证据校验、审核和图谱投影仍保留。

## 顶层字段

| 字段 | 必填 | 说明 |
|---|---|---|
| `schema_version` | 是 | 固定为字符串 `"1"`。 |
| `name` | 是 | 规则名称。 |
| `description` | 否 | 规则用途和适用范围。 |
| `application_mode` | 否 | `extend` 或 `replace`，默认 `extend`。 |
| `exclusion_patterns` | 否 | 正则排除规则；命中句子不参与用户规则抽取。 |
| `entity_rules` | 至少一类规则 | 实体词典和正则规则。 |
| `relation_rules` | 至少一类规则 | 关系正则规则。 |
| `event_rules` | 至少一类规则 | 事件触发词或正则规则。 |

实体、关系和事件规则的 `id` 必须全局唯一。

## 实体规则

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | 规则唯一标识。 |
| `entity_type` | 是 | `Person`、`Organization`、`Country`、`Location`、`Facility`、`Equipment`。 |
| `canonical` | 是 | 规范名称，可使用 `{value}` 引用命中的原文。 |
| `terms` | 二选一 | 实体名称或别名列表。 |
| `patterns` | 二选一 | 正则列表；命名分组 `value` 存在时使用该分组。 |
| `exclusions` | 否 | 当前规则的局部排除正则。 |
| `case_sensitive` | 否 | 默认 `false`。 |
| `confidence` | 否 | 0 到 1，默认 `0.82`。 |

## 关系规则

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | 规则唯一标识。 |
| `predicate` | 是 | 平台支持的标准关系谓词，例如 `驶往`、`经过`、`驻泊`、`隶属`。 |
| `patterns` | 是 | 必须包含命名分组 `(?P<subject>...)` 和 `(?P<object>...)`。 |
| `subject_types` | 是 | 主体允许的实体类型。 |
| `object_types` | 是 | 客体允许的实体类型。 |
| `modality` | 否 | `actual`、`planned`、`possible`、`reported`、`denied`。 |
| `source_stance` | 否 | 默认 `own_assessment`。 |
| `confidence` | 否 | 0 到 1。 |

正则只能定义匹配方式，不能上传或执行 Python、JavaScript 等任意代码。

## 事件规则

| 字段 | 必填 | 说明 |
|---|---|---|
| `id` | 是 | 规则唯一标识。 |
| `event_type` | 是 | 事件类型名称。 |
| `triggers` | 二选一 | 事件触发词列表。 |
| `patterns` | 二选一 | 事件正则列表。 |
| `participant_types` | 否 | 可作为事件参与方的实体类型。 |
| `location_types` | 否 | 可作为事件地点的实体类型。 |
| `confidence` | 否 | 0 到 1。 |

事件参与者、地点和关系均从同一句原文中解析，并自动绑定字符区间和原文证据。

## 合法示例

```yaml
schema_version: "1"
name: 舰艇与港口示例规则
description: 识别指定舰艇和港口，并抽取驶往关系与事件。
application_mode: extend
entity_rules:
  - id: example-ship
    entity_type: Equipment
    canonical: "{value}"
    terms:
      - 临海舰
      - 宁川舰
  - id: example-port
    entity_type: Facility
    canonical: "{value}"
    patterns:
      - "(?P<value>[\\u4e00-\\u9fff]{2,12}(?:军港|码头|港口))"
relation_rules:
  - id: example-transit
    predicate: 驶往
    patterns:
      - "(?P<subject>临海舰|宁川舰)(?:驶往|前往)(?P<object>[\\u4e00-\\u9fff]{2,12}(?:军港|码头|港口))"
    subject_types:
      - Equipment
    object_types:
      - Facility
event_rules:
  - id: example-transit-event
    event_type: 舰艇机动
    triggers:
      - 驶往
      - 前往
    participant_types:
      - Equipment
    location_types:
      - Facility
```

页面中的“下载 YAML 示例”和“下载 JSON 示例”与后端校验使用同一份模板，可直接修改后上传。

## 失败策略

以下情况会在任务创建前拒绝请求：

- 文件不是合法 UTF-8 JSON/YAML。
- 必填字段缺失、类型错误或规则 ID 重复。
- 正则语法错误、过长或存在明显的灾难性回溯结构。
- 关系正则缺少 `subject` 或 `object` 命名分组。
- 关系谓词不是平台支持的标准谓词。
- 规则校验值与上传记录不一致。

用户规则在运行中失败时，任务以失败状态结束并保留阶段错误，不会自动改用默认规则。
