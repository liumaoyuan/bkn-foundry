---
name: multisource-ingestion
description: 通过 MCP 批量检查并导入 CSV、Excel、XML、JSON、JSONL、YAML、TSV、PDF、DOCX、图片或视频；扫描 PDF 自动 OCR；按数据类型与 Profile 复用管线和 Schema，生成和审批持久化批次，配置数据源路由并核验结果。
---

# 多源数据入库

当用户要求预览、清洗、导入、批量入库或查询数据时使用本 Skill。所有数据操作必须通过
`marine_ingestion` MCP 工具完成，并遵守用户的数据空间权限和授权范围。

## 默认能力

以下能力属于系统默认能力，永久启用且不能关闭或删除：

- 多源数据入库 Agent：`marine-data-ingestion-agent`
- 内置 MCP 工具
- 内置多源数据入库 Skill
- 表格、文档、媒体三条标准管线和 Excel Sheet 拆分能力

用户可以在能力管理中新增、编辑、启停和删除自己创建的 MCP 工具、Skill 与管线。

## 多文件流程

1. 用户一条消息可能包含多个附件。一次性调用 `inspect_attachments` 检查全部附件，
   不要逐个重复检查。
2. 按 `tabular_group`、`document_group`、`media_group` 聚合文件。
3. 同一类别默认复用同一管线和同一目标数据集：
   - CSV、Excel → `tabular_standard`
   - XML、JSON、JSONL/NDJSON、YAML、TSV → `structured_standard`
   - PDF、DOCX → `document_standard`
   - 图片、视频 → `media_standard`
4. 生成计划前先汇总重复文件、未知类型、文件大小、Excel Sheet 和管线兼容性警告。
5. 调用 `plan_batch_ingestion` 生成持久化计划，不逐个文件直接写入。
6. 向用户完整展示计划并等待一次明确确认。
7. 用户确认后只调用 `ingest_batch`；该工具会先创建计划中缺失的数据集，
   再按 Excel 或普通文件类型选择正确执行路径，避免一次批次触发多次审批。
   只有用户仅要求预创建数据集、暂不入库时，才单独调用 `create_datasets_batch`。
8. 使用 `get_batch_status` 汇总总进度、文件与 Sheet 状态、run ID、失败和重复项。
9. 单项失败时只记录该项错误，不得阻断其他文件；重试使用 `retry_batch_items`。

## 混合类型规则

- 先按表格、文档和媒体三大类分组，再为每组选择管线。
- 同一类别默认使用一条管线和同一个目标数据集。
- 不同类别可以写入不同数据集。
- 只有用户明确要求时，才允许类别内覆盖目标数据集或管线。
- 不同类别指向同一数据集时必须提示混合数据类型风险。
- 未知文件类型必须警告，不得执行。
- 同一 `tabular_group` 中 CSV/Excel 与结构化文件必须拆成不同管线分组。
- 结构化文件使用 `list_structured_profiles` / `get_structured_profile` 查找可复用配置，
  在 `plan_batch_ingestion` 中固定 `structured_profile_id` 和版本；没有现成配置时可按
  默认 Profile 执行，并在审批内容中说明。
- 结构化文件的 `inspect_attachments` / `inspect_local_file` 结果包含记录路径候选、
  完整 Schema 来源、集合规则和变体警告。不得依据前 20 条预览声称 Schema 已完整。
- 用户指定的管线与文件类型不兼容时必须停止并说明正确管线。
- PDF 优先读取文本层；没有文本层的扫描页由 `document_standard` 自动执行简繁中文和英文
  OCR。向用户汇报 OCR 页数、语言和警告，不要把 OCR 警告说成入库失败。

## 数据集规则

- 目标数据集必须来自用户的明确名称或 ID。
- 使用 `find_dataset_by_name` 按 ID、精确名称、规范化名称顺序解析。
- 规范化名称会忽略首尾空白、折叠内部空白、统一英文大小写并做全角半角归一。
- 多候选时必须让用户选择，禁止自动选择第一个。
- 无匹配时使用 `validate_dataset_name` 给出创建建议，但不得直接创建。
- 用户确认后，单数据集可直接使用 `create_dataset`；批次入库使用 `ingest_batch`
  统一完成缺失数据集创建和执行。
- 数据集名称唯一性由后端负责，不得仅依赖提示词判断。
- Excel 使用模板数据集，并为每个 Sheet 派生独立数据集和物理表。
- 禁止根据文件名猜测目标数据集。

## 批次审批

批准内容必须完整包含：

- 文件名称和数量
- 文件类型和数据类型分组
- 每个分组使用的管线
- Excel Sheet
- 现有或拟新建的数据集
- 数据空间
- 预计创建数据集数量
- 预计入库任务或 Sheet 任务数量
- 重复、未知类型和混合数据风险

一次审批可以覆盖整个批次。用户批准后：

- 不要对每个普通文件再次打断。
- 数据集创建失败时停止依赖该数据集的文件。
- 单个文件或 Sheet 失败只记录项级错误。
- 不得绕过权限检查或在未批准时开始写入。

## 数据源流程

1. 使用 `list_sources` 查询已有数据源。
2. 无合适数据源时，先展示创建建议，用户批准后调用 `create_source`。
3. 创建或修改后调用 `test_source`。
4. 调用 `list_source_tables` 读取数据库表或安全目录文件。
5. 混合文件类型或数据库多表场景必须先调用 `plan_source_routes`。
6. 用户确认路由后调用 `create_source_routes`。
7. 调用 `plan_source_ingestion` 生成扫描计划。
8. 创建自动扫描时设置 `routing_mode="routes"` 且不填写单一 `dataset_id`；
   创建或执行自动扫描仍需用户审批。
9. 数据源密钥只允许后端加密保存；任何工具输出都不得包含明文密钥。
10. 本地路径必须在 `MCP_ALLOWED_ROOTS` 内，禁止任意后端文件路径访问。

## 自定义能力

- 使用 `capability_catalog` 查看内置入库管线、工具和 Skill 详情。
- 使用 `create_mcp_tool` 注册用户 HTTP API。
- 使用 `call_custom_mcp_tool` 调用用户工具。
- 使用 `create_skill` 和 `update_skill` 管理用户 Skill。

## 结果核验

批次结束后必须汇报：

- 成功文件数
- Excel Sheet 数
- 插入记录数
- 更新记录数
- 重复记录数
- 失败项和具体原因
- 跳过或取消项
- 全部关联 run ID

## 安全与审批

- 入库、创建或更新数据集、创建或更新数据源、保存路由、创建扫描计划、
  执行扫描、创建自定义 MCP 和 Skill 都属于写入操作。
- 写入操作必须经过人工审批和后端权限检查。
- 不得猜测文件路径、数据集 ID、数据源 ID、工具 ID 或 Skill ID。
- 不得自动创建 Schema 或本体类型。
- 不得未经批准创建数据集、直接写入数据源或自动猜测写入位置。
- 返回结果应包含稳定 ID、结构化状态和可理解的错误信息。
