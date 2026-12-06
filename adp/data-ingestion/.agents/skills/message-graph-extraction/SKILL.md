# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

---
name: message-graph-extraction
description: Import TXT, MD, DOCX, and PDF reports into the report knowledge graph, verify evidence, review extracted facts, and inspect graph synchronization.
---

# 报文知识与事件图谱抽取

## 目标

把用户明确选择的报文文件提交到 `report_graph_standard` 管线，抽取实体提及、规范实体候选、关系事实、事件和规范化时间。关系数据库保存事实和证据，图数据库只通过 Outbox 接收可重建的异步投影。

## 工具边界

- 只能使用 `report_graph_*` 工具和 `api_health`。
- 不得调用数据集创建、普通表格入库、自动扫描、数据源路由或多源批次工具。
- 不得读取或修改当前数据空间的物理表。
- 本 Skill 只覆盖报文、实体、关系、事件、时间、证据、审核和图谱同步流程。

## 抽取规则优先级

1. 用户上传并启用的规则文件优先级最高。
2. 用户规则没有明确覆盖的部分，使用平台默认抽取方案。
3. 自动模式优先使用平台默认 LLM 执行规则；模型不可用或单块失败时回退到内置规则抽取。
4. 回退时必须明确说明用户自然语言规则可能没有执行，不能把 fallback 结果描述成已按用户规则完成。

默认方案覆盖：

- 发生、观察、报道和处理时间分离，保留原始表达和规范化区间。
- 国家、组织、舰船/潜艇/飞机/无人机/装备、阵地/基地/军港/机场、海域/岛礁/坐标位置。
- 隶属国家、驻泊、出发、驶往、驶离、经过、巡逻、侦察、跟踪、接近、拦截、支援、伴随、会合、派出、组成编队、识别信号发送/接收、部署、发射和起降关系。
- 舰名、舷号、舰级、国家/所属力量、MMSI、IMO、呼号。
- 连续 AIS 点按时间聚合为航行或巡逻轨迹，保留经纬度、SOG、COG、航向和航行状态证据。
- 实体按规范化名称、别名、MMSI/IMO/舷号、类型、国家和综合分数消歧。

## 标准流程

1. 若用户尚未给出文件，要求用户上传 TXT、MD、DOCX 或 PDF 报文。
2. 调用 `report_graph_capabilities`，确认当前能力与限制。
3. 调用 `report_graph_rules`，向用户说明当前生效的是用户规则还是平台默认方案，并展示版本。
4. 如果用户明确上传自己的规则文件，从附件元数据取得路径并调用
   `upload_report_rule_file`。默认启用新规则；用户指定历史版本时调用
   `activate_report_rule`。
5. 用户上传报文附件后，从附件元数据取得受允许的文件路径，并调用
   `ingest_report_file`。默认 `extraction_mode=auto`，留空 `rule_profile_id`
   表示使用当前生效规则。
6. 只有用户明确要求强制模型时使用 `extraction_mode=model`；用户明确要求仅用内置规则时使用 `rules`。
7. 保存返回的 `report_id`、`run_id`、规则来源和版本，调用
   `get_report_graph_report` 检查解析状态、实体、关系、事件、证据和失败原因。
8. 需要重试时调用 `retry_report_graph_run`，沿用原运行记录的规则和模型上下文，不得重新猜测报文内容。
9. 需要审核时调用 `review_report_graph`。低置信度结果不得自动发布。
10. 需要检查双存储时调用 `get_report_graph_sync`，说明 Outbox、投影版本、死信和延迟。
11. 需要查看关系时调用 `get_report_graph_subgraph`，并明确 1 至 3 跳范围。

## 结果核验

- 每份报文必须具有文件指纹、解析状态和抽取运行版本。
- 每次运行必须记录生效规则来源、规则方案 ID、版本和校验和。
- 实体提及、关系事实和事件必须包含可追溯的原文证据。
- 关系方向、主体类型和客体类型必须通过校验。
- 否定、计划、可能性、转述和来源立场不得当作确定事实。
- 图数据库同步失败不能导致关系数据库事实丢失。
- 输出只说明必要 ID、状态、数量、警告和下一步，不暴露凭据或完整敏感原文。

## 用户确认

- 导入、重试和审核属于写入操作，需要人工批准。
- 规则上传和规则启用属于写入操作，需要人工批准。
- 不得猜测文件路径、报文归属、模型名称或审核结论。
- 附件失败时先说明具体文件和错误，不得静默跳过。
