from __future__ import annotations

import os
from typing import Any

from sqlalchemy import select

from .config import AGENT_MAX_TOOL_ROUNDS, AGENT_MCP_URL, PROJECT_DIR
from .data_source_service import public_source_config
from .query_safety import ordered_models


SKILL_DIR = PROJECT_DIR / ".agents" / "skills" / "multisource-ingestion"
SKILL_PATH = SKILL_DIR / "SKILL.md"
REPORT_AGENT_KEY = "marine-message-graph-agent"
REPORT_SKILL_DIR = PROJECT_DIR / ".agents" / "skills" / "message-graph-extraction"
REPORT_SKILL_PATH = REPORT_SKILL_DIR / "SKILL.md"
DSH_CONFIG_PATH = PROJECT_DIR / "docs" / "dsh-mcp.example.yml"
AGENT_KEY = "marine-data-ingestion-agent"
AGENT_TYPE = "ingestion"
TOOL_PROFILE = "data-ingestion"
AGENT_PROFILES = {
    AGENT_KEY: {
        "agent_type": AGENT_TYPE,
        "tool_profile": TOOL_PROFILE,
        "skill": "multisource-ingestion",
        "approval_profile": "data-ingestion-writes",
        "implemented": True,
    },
    REPORT_AGENT_KEY: {
        "agent_type": "message-graph",
        "tool_profile": "message-graph-extraction",
        "skill": "message-graph-extraction",
        "approval_profile": "message-graph-writes",
        "implemented": True,
    },
}
REPORT_GRAPH_PROFILE_TOOLS = frozenset(
    {
        "api_health",
        "get_report_graph_storage_target",
        "report_graph_capabilities",
        "report_graph_rules",
        "upload_report_rule_file",
        "list_report_graph_reports",
        "get_report_graph_report",
        "ingest_report_file",
        "submit_report_extraction_batch",
        "get_bulk_batch_status",
        "pause_bulk_batch",
        "resume_bulk_batch",
        "cancel_bulk_batch",
        "retry_bulk_batch",
        "retry_report_graph_run",
        "list_report_graph_entities",
        "list_report_graph_assertions",
        "get_report_graph_timeline",
        "get_report_graph_subgraph",
        "get_report_graph_sync",
        "review_report_graph",
    }
)


def tool_allowed_for_profile(tool_name: str, tool_profile: str) -> bool:
    if tool_profile == "data-ingestion":
        return tool_name not in REPORT_GRAPH_PROFILE_TOOLS
    if tool_profile == "message-graph-extraction":
        return tool_name in REPORT_GRAPH_PROFILE_TOOLS
    return False


MCP_TOOLS = [
    {
        "name": "api_health",
        "display_name": "服务健康检查",
        "description": "检查入库 API 是否可访问。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "storage_info",
        "display_name": "存储落点",
        "description": "查看当前 MariaDB 与本地文件或 OpenBKN MinIO 落点。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_datasets",
        "display_name": "数据集目录",
        "description": "列出可写入的数据集及其表摘要，避免 Agent 猜测 dataset_id。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_tables",
        "display_name": "数据集表列表",
        "description": "列出指定数据集下的表；多表数据集必须先选择 table_id。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "find_dataset_by_name",
        "display_name": "解析目标数据集",
        "description": "按 ID、精确名称或规范化名称查找数据集；多候选时返回歧义。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_dataset",
        "display_name": "数据集详情",
        "description": "按稳定 ID 读取数据集详情。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "validate_dataset_name",
        "display_name": "校验数据集名称",
        "description": "由后端检查名称合法性和数据空间内规范化重名。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_dataset",
        "display_name": "创建数据集",
        "description": "在用户确认创建建议后创建一个数据集。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_dataset_schema",
        "display_name": "数据集结构",
        "description": "读取单表数据集或指定表的字段结构；多表未指定 table_id 时返回表列表。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_table_schema",
        "display_name": "表结构",
        "description": "读取指定 DatasetTable 的字段名、数据类型、可空性和主键。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_dataset_record_changes",
        "display_name": "增量读取规范数据",
        "description": "按稳定游标分批读取数据集新增记录，供增量处理使用。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_pipeline_templates",
        "display_name": "入库管线目录",
        "description": "读取管线模板、支持文件和全部执行阶段。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_structured_profiles",
        "display_name": "结构化解析 Profile",
        "description": "列出当前数据空间可复用的结构化解析 Profile 及激活版本。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_structured_profile",
        "display_name": "结构化 Profile 详情",
        "description": "读取 Profile 的记录路径、容器、集合、映射、主键和 Schema 演进策略。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "inspect_local_file",
        "display_name": "文件预览",
        "description": "识别文件、类型、样例、多 Sheet 和推荐管线，不写入数据。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "inspect_attachments",
        "display_name": "批量检查附件",
        "description": "一次检查多个附件，返回类型、预览、Excel Sheet、推荐管线和重复指纹。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "plan_batch_ingestion",
        "display_name": "生成入库批次计划",
        "description": "按数据类型分组生成可确认、可持久化的批量入库计划，不执行写入。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_datasets_batch",
        "display_name": "批量创建目标数据集",
        "description": "按已确认计划创建缺失数据集，并重新校验稳定 ID。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "ingest_batch",
        "display_name": "执行入库批次",
        "description": "执行已确认计划，普通文件与 Excel Sheet 使用正确管线并隔离单文件失败。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_batch_status",
        "display_name": "批次进度",
        "description": "读取批次总体、逐文件、逐 Sheet 状态和关联 run ID。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "retry_batch_items",
        "display_name": "重试失败项",
        "description": "重试批次中指定失败项；不传项 ID 时重试全部失败项。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "cancel_batch",
        "display_name": "取消批次",
        "description": "取消尚未执行的批次项。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "ingest_local_file",
        "display_name": "文件入库",
        "description": "将允许目录内的文件通过完整管线写入规范数据库。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "ingest_text",
        "display_name": "文本内容入库",
        "description": "写入 Agent 生成的小型 CSV、JSON 或 Markdown。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_ingestion_run",
        "display_name": "任务核验",
        "description": "读取任务状态、数量和七个执行阶段。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "query_dataset_records",
        "display_name": "规范数据查询",
        "description": "分页查询入库记录，用于验证最终结果。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_sources",
        "display_name": "数据源列表",
        "description": "列出已配置数据源，敏感配置自动脱敏。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_source",
        "display_name": "数据源详情",
        "description": "读取指定数据源详情。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "test_source",
        "display_name": "测试数据源连接",
        "description": "测试已保存数据源连接并更新连接状态。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_source",
        "display_name": "创建数据源",
        "description": "在用户批准后创建数据源，密钥由后端加密保存。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "update_source",
        "display_name": "更新数据源",
        "description": "在用户批准后更新数据源配置。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "list_source_tables",
        "display_name": "数据源目录",
        "description": "列出数据库表或安全目录中的文件。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "plan_source_ingestion",
        "display_name": "生成数据源扫描计划",
        "description": "基于已有路由生成扫描计划，不创建或执行任务。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "plan_source_routes",
        "display_name": "生成数据源路由计划",
        "description": "校验文件类型或数据库表到目标数据集的路由。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_source_routes",
        "display_name": "保存数据源路由",
        "description": "在用户确认后保存数据源到目标数据集的路由。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_source_routes",
        "display_name": "数据源路由",
        "description": "读取数据源已经配置的路由。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_scan_jobs",
        "display_name": "自动扫描任务",
        "description": "查看用户配置的自动扫描、执行计划和最近状态。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_scan_job",
        "display_name": "创建自动扫描",
        "description": "按间隔、每日、每周或 Cron 创建自动扫描任务。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_scan_job",
        "display_name": "扫描任务详情",
        "description": "读取扫描计划、下次执行时间和最近错误。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "run_scan_job_now",
        "display_name": "立即执行扫描",
        "description": "跳过等待立即执行一个扫描任务。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "capability_catalog",
        "display_name": "能力目录",
        "description": "读取 MCP 工具、Skill 和内置入库管线的完整定义。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "create_mcp_tool",
        "display_name": "创建 MCP 工具",
        "description": "把用户提供的 HTTP 接口注册为新的 MCP 工具。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "call_custom_mcp_tool",
        "display_name": "调用自定义 MCP",
        "description": "按工具 ID 执行用户新增的 MCP HTTP 工具。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "create_skill",
        "display_name": "创建 Skill",
        "description": "创建新的用户 Skill，供 Agent 在后续任务中加载。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "update_skill",
        "display_name": "编辑 Skill",
        "description": "修改用户 Skill 的 Markdown 内容、名称或说明。",
        "read_only": False,
        "requires_approval": True,
    },
]

REPORT_GRAPH_MCP_TOOLS = [
    {
        "name": "get_report_graph_storage_target",
        "display_name": "确认图谱存储位置",
        "description": "读取当前数据空间、物理数据库和目标图谱库，导入前必须展示给用户确认。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "report_graph_capabilities",
        "display_name": "报文图谱能力",
        "description": "读取支持的报文类型、抽取阶段、图投影和审核能力。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "report_graph_rules",
        "display_name": "报文抽取规则",
        "description": "读取平台默认方案和用户上传的规则版本，供用户为本次报文明确选择。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "upload_report_rule_file",
        "display_name": "上传抽取规则",
        "description": (
            "把用户指定的 TXT、MD、DOCX、PDF、YAML 或 JSON Agent 规则文件"
            "保存为可版本化方案；不会保存到无 Agent 规则库。"
        ),
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "list_report_graph_reports",
        "display_name": "报文任务列表",
        "description": "分页查询当前数据空间的报文抽取任务。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_report_graph_report",
        "display_name": "报文抽取详情",
        "description": "读取报文、抽取运行、证据、实体和关系摘要。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "ingest_report_file",
        "display_name": "导入报文并抽取",
        "description": (
            "把允许目录中的普通报文、图片，或已由用户明确选择类型的"
            "射击公告/通用军事表格 CSV/Excel/ZIP 提交到报文图谱管线。"
        ),
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "submit_report_extraction_batch",
        "display_name": "批量提交报文抽取",
        "description": "按结构化清单一次提交多份报文及各文件规则、表格类型，返回统一父批次。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "get_bulk_batch_status",
        "display_name": "批量任务进度",
        "description": "读取持久化批次摘要并分页查看子项，不一次加载全部任务。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "pause_bulk_batch",
        "display_name": "暂停批量任务",
        "description": "在安全边界暂停批次继续领取新任务。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "resume_bulk_batch",
        "display_name": "继续批量任务",
        "description": "恢复已暂停的批次。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "cancel_bulk_batch",
        "display_name": "取消批量任务",
        "description": "取消等待项并在安全边界停止运行项。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "retry_bulk_batch",
        "display_name": "重试批量失败项",
        "description": "重试整个批次或指定的失败子项。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "retry_report_graph_run",
        "display_name": "重试报文抽取",
        "description": "重试失败或需要重新执行的报文抽取运行。",
        "read_only": False,
        "requires_approval": True,
    },
    {
        "name": "list_report_graph_entities",
        "display_name": "实体实例",
        "description": "分页查询规范实体、状态和置信度。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "list_report_graph_assertions",
        "display_name": "关系事实",
        "description": "分页查询关系事实、时间、来源立场和同步状态。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_report_graph_timeline",
        "display_name": "报文时间轴",
        "description": "读取事件和关系事实规范化后的时间轴。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_report_graph_subgraph",
        "display_name": "实体邻域图",
        "description": "读取一个实体指定跳数内的规范关系或证据邻域。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "get_report_graph_sync",
        "display_name": "图同步状态",
        "description": "读取 Outbox、投影版本、失败队列和同步延迟。",
        "read_only": True,
        "requires_approval": False,
    },
    {
        "name": "review_report_graph",
        "display_name": "审核抽取结果",
        "description": "批准、驳回、发布或撤回实体、关系事实和事件。",
        "read_only": False,
        "requires_approval": True,
    },
]
MCP_TOOLS.extend(REPORT_GRAPH_MCP_TOOLS)

TOOL_INPUT_DETAILS: dict[str, dict[str, Any]] = {
    "get_report_graph_storage_target": {
        "arguments": [],
        "returns": "数据空间、物理数据库、图谱库和逻辑隔离说明",
    },
    "report_graph_capabilities": {
        "arguments": [],
        "returns": "报文类型、抽取阶段、审核和投影能力",
    },
    "report_graph_rules": {
        "arguments": [],
        "returns": "生效规则、默认规则、用户规则版本和优先级",
    },
    "upload_report_rule_file": {
        "arguments": [
            {"name": "file_path", "type": "string", "required": True},
            {"name": "name", "type": "string", "required": False},
        ],
        "returns": "规则的 ID、版本、校验和和上传状态",
    },
    "list_report_graph_reports": {
        "arguments": [
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "query", "type": "string", "required": False},
            {"name": "status", "type": "string", "required": False},
            {"name": "report_type", "type": "string", "required": False},
        ],
        "returns": "分页报文任务",
    },
    "get_report_graph_report": {
        "arguments": [
            {"name": "report_id", "type": "string", "required": True},
        ],
        "returns": "报文抽取详情和证据",
    },
    "ingest_report_file": {
        "arguments": [
            {"name": "file_path", "type": "string", "required": True},
            {"name": "title", "type": "string", "required": False},
            {"name": "report_type", "type": "string", "required": False},
            {"name": "issuer", "type": "string", "required": False},
            {"name": "receiver", "type": "string", "required": False},
            {"name": "issued_at", "type": "string", "required": False},
            {"name": "received_at", "type": "string", "required": False},
            {"name": "classification", "type": "string", "required": False},
            {"name": "security_scope", "type": "string", "required": False},
            {"name": "timezone", "type": "string", "required": False},
            {"name": "rule_profile_id", "type": "string", "required": False},
            {"name": "model_id", "type": "string", "required": False},
            {"name": "model_name", "type": "string", "required": False},
            {
                "name": "table_type",
                "type": "string",
                "required": False,
                "description": "表格文件必填：shooting_bulletin 或 spreadsheet_table",
            },
            {"name": "wait", "type": "boolean", "required": False},
        ],
        "returns": "报文任务 ID、运行 ID 和本次生效规则版本；默认提交后立即返回",
    },
    "submit_report_extraction_batch": {
        "arguments": [
            {"name": "items", "type": "array", "required": True},
        ],
        "returns": "统一批次 ID、批次摘要和前 20 条提交结果",
    },
    "get_bulk_batch_status": {
        "arguments": [
            {"name": "batch_id", "type": "string", "required": True},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "status", "type": "string", "required": False},
        ],
        "returns": "批次汇总、等待原因和分页子项",
    },
    "pause_bulk_batch": {
        "arguments": [
            {"name": "batch_id", "type": "string", "required": True},
        ],
        "returns": "暂停后的批次摘要",
    },
    "resume_bulk_batch": {
        "arguments": [
            {"name": "batch_id", "type": "string", "required": True},
        ],
        "returns": "恢复后的批次摘要",
    },
    "cancel_bulk_batch": {
        "arguments": [
            {"name": "batch_id", "type": "string", "required": True},
            {"name": "reason", "type": "string", "required": False},
        ],
        "returns": "取消后的批次摘要",
    },
    "retry_bulk_batch": {
        "arguments": [
            {"name": "batch_id", "type": "string", "required": True},
            {"name": "item_ids", "type": "array", "required": False},
        ],
        "returns": "重试后的批次摘要",
    },
    "retry_report_graph_run": {
        "arguments": [
            {"name": "run_id", "type": "string", "required": True},
        ],
        "returns": "重试后的抽取运行",
    },
    "list_report_graph_entities": {
        "arguments": [
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "query", "type": "string", "required": False},
            {"name": "entity_type", "type": "string", "required": False},
            {"name": "status", "type": "string", "required": False},
        ],
        "returns": "分页规范实体",
    },
    "list_report_graph_assertions": {
        "arguments": [
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "predicate", "type": "string", "required": False},
            {"name": "status", "type": "string", "required": False},
        ],
        "returns": "分页关系事实",
    },
    "get_report_graph_timeline": {
        "arguments": [
            {"name": "start_at", "type": "string", "required": False},
            {"name": "end_at", "type": "string", "required": False},
            {"name": "limit", "type": "integer", "required": False},
        ],
        "returns": "事件和关系事实时间轴",
    },
    "get_report_graph_subgraph": {
        "arguments": [
            {"name": "entity_id", "type": "string", "required": True},
            {"name": "hops", "type": "integer", "required": False},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "include_unreviewed", "type": "boolean", "required": False},
            {
                "name": "mode",
                "type": "string",
                "required": False,
                "description": "canonical 或 evidence",
            },
            {
                "name": "evidence_depth",
                "type": "string",
                "required": False,
                "description": "summary、assertion 或 evidence",
            },
        ],
        "returns": "分页实体邻域、关系补全节点和按需展开的证据",
    },
    "get_report_graph_sync": {
        "arguments": [],
        "returns": "Outbox、投影版本、死信和同步延迟",
    },
    "review_report_graph": {
        "arguments": [
            {"name": "target_type", "type": "string", "required": True},
            {"name": "target_id", "type": "string", "required": True},
            {"name": "decision", "type": "string", "required": True},
            {"name": "reason", "type": "string", "required": False},
        ],
        "returns": "审核决定",
    },
    "api_health": {"arguments": [], "returns": "服务状态、控制库状态和时间"},
    "storage_info": {"arguments": [], "returns": "数据库落点、对象存储和空间信息"},
    "list_datasets": {
        "arguments": [{"name": "query", "type": "string", "required": False}],
        "returns": "数据集 ID、名称、类型、表摘要、记录数和最近入库时间",
    },
    "list_tables": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
        ],
        "returns": "表 ID、表名、类型、字段结构、记录数和当前版本",
    },
    "find_dataset_by_name": {
        "arguments": [
            {"name": "dataset_ref", "type": "string", "required": True},
        ],
        "returns": "解析状态、匹配方式、唯一数据集或候选列表",
    },
    "get_dataset": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
        ],
        "returns": "数据集详情",
    },
    "validate_dataset_name": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "dataset_id", "type": "string", "required": False},
        ],
        "returns": "规范化名称、合法性和重名冲突",
    },
    "create_dataset": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "data_type", "type": "string", "required": False},
            {"name": "description", "type": "string", "required": False},
            {"name": "upsert_keys", "type": "array", "required": False},
            {"name": "source_metadata", "type": "object", "required": False},
        ],
        "returns": "新数据集及稳定 ID",
    },
    "get_dataset_schema": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "table_id", "type": "string", "required": False},
            {"name": "sample_size", "type": "integer", "required": False},
        ],
        "returns": "抽样字段、类型、可空性和样本数；多表未指定 table_id 时返回 tables",
    },
    "get_table_schema": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "table_id", "type": "string", "required": True},
            {"name": "sample_size", "type": "integer", "required": False},
        ],
        "returns": "指定表的字段、类型、可空性、主键和样本数",
    },
    "get_dataset_record_changes": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "cursor", "type": "string", "required": False},
            {"name": "limit", "type": "integer", "required": False},
        ],
        "returns": "增量记录、下一页游标和是否还有数据",
    },
    "list_pipeline_templates": {"arguments": [], "returns": "全部管线及步骤"},
    "inspect_local_file": {
        "arguments": [{"name": "file_path", "type": "string", "required": True}],
        "returns": "文件类型、预览、Sheet、警告和推荐管线",
    },
    "inspect_attachments": {
        "arguments": [
            {"name": "attachment_ids", "type": "array", "required": True},
        ],
        "returns": "全部附件的预览、Sheet、推荐管线、重复指纹和警告",
    },
    "plan_batch_ingestion": {
        "arguments": [
            {"name": "attachment_ids", "type": "array", "required": True},
            {"name": "groups", "type": "array", "required": True},
        ],
        "returns": "持久化 AgentBatchPlan ID、分组、文件项、汇总和警告",
    },
    "create_datasets_batch": {
        "arguments": [{"name": "plan_id", "type": "string", "required": True}],
        "returns": "更新后的批次计划和数据集稳定 ID",
    },
    "ingest_batch": {
        "arguments": [{"name": "plan_id", "type": "string", "required": True}],
        "returns": "已启动批次的状态与计划 ID",
    },
    "get_batch_status": {
        "arguments": [
            {"name": "plan_id", "type": "string", "required": True},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
        ],
        "returns": "总进度、分页逐文件、逐 Sheet 状态、run ID 和错误",
    },
    "retry_batch_items": {
        "arguments": [
            {"name": "plan_id", "type": "string", "required": True},
            {"name": "item_ids", "type": "array", "required": False},
        ],
        "returns": "重新启动的批次状态",
    },
    "cancel_batch": {
        "arguments": [{"name": "plan_id", "type": "string", "required": True}],
        "returns": "取消后的批次汇总",
    },
    "ingest_local_file": {
        "arguments": [
            {"name": "file_path", "type": "string", "required": True},
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "table_id", "type": "string", "required": False},
            {"name": "template_code", "type": "string", "required": False},
            {"name": "source_id", "type": "string", "required": False},
            {"name": "wait", "type": "boolean", "required": False},
        ],
        "returns": "入库任务 ID 和 queued/running 状态；默认提交后立即返回",
    },
    "ingest_text": {
        "arguments": [
            {"name": "content", "type": "string", "required": True},
            {"name": "filename", "type": "string", "required": True},
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "table_id", "type": "string", "required": False},
            {"name": "template_code", "type": "string", "required": False},
            {"name": "wait", "type": "boolean", "required": False},
        ],
        "returns": "入库任务 ID 和 queued/running 状态；默认提交后立即返回",
    },
    "get_ingestion_run": {
        "arguments": [{"name": "run_id", "type": "string", "required": True}],
        "returns": "任务状态、阶段详情和数量统计",
    },
    "query_dataset_records": {
        "arguments": [
            {"name": "dataset_id", "type": "string", "required": True},
            {"name": "table_id", "type": "string", "required": False},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "query", "type": "string", "required": False},
        ],
        "returns": "规范记录分页结果",
    },
    "list_sources": {"arguments": [], "returns": "脱敏后的数据源列表"},
    "get_source": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
        ],
        "returns": "脱敏后的数据源详情",
    },
    "test_source": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
        ],
        "returns": "连接测试结果和更新后的状态",
    },
    "create_source": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "source_type", "type": "string", "required": True},
            {"name": "config", "type": "object", "required": True},
        ],
        "returns": "脱敏后的新数据源",
    },
    "update_source": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
            {"name": "name", "type": "string", "required": False},
            {"name": "source_type", "type": "string", "required": False},
            {"name": "config", "type": "object", "required": False},
        ],
        "returns": "脱敏后的更新结果",
    },
    "list_source_tables": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
            {"name": "q", "type": "string", "required": False},
            {"name": "kind", "type": "string", "required": False},
        ],
        "returns": "分页数据库表或目录文件、搜索筛选结果和总数",
    },
    "plan_source_ingestion": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
        ],
        "returns": "扫描类型、路由和审批要求",
    },
    "plan_source_routes": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
            {"name": "routes", "type": "array", "required": True},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
        ],
        "returns": "分页返回路由计划、目标数据集、覆盖统计和兼容性警告",
    },
    "create_source_routes": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
            {"name": "routes", "type": "array", "required": True},
        ],
        "returns": "已保存路由总数、稳定 ID 和前 100 条分块摘要",
    },
    "get_source_routes": {
        "arguments": [
            {"name": "source_id", "type": "string", "required": True},
            {"name": "page", "type": "integer", "required": False},
            {"name": "page_size", "type": "integer", "required": False},
        ],
        "returns": "分页返回数据源路由列表、总数和下一页",
    },
    "list_scan_jobs": {"arguments": [], "returns": "自动扫描计划和状态"},
    "create_scan_job": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "source_id", "type": "string", "required": True},
            {"name": "scan_type", "type": "string", "required": True},
            {"name": "dataset_id", "type": "string", "required": False},
            {
                "name": "routing_mode",
                "type": "string",
                "required": False,
            },
            {"name": "schedule_type", "type": "string", "required": False},
        ],
        "returns": "新扫描计划及下次执行时间",
    },
    "get_scan_job": {
        "arguments": [{"name": "job_id", "type": "string", "required": True}],
        "returns": "计划、状态和最近错误",
    },
    "run_scan_job_now": {
        "arguments": [{"name": "job_id", "type": "string", "required": True}],
        "returns": "扫描后的计划状态",
    },
    "capability_catalog": {
        "arguments": [],
        "returns": "自定义 MCP、Skill 和内置入库管线",
    },
    "create_mcp_tool": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "display_name", "type": "string", "required": True},
            {"name": "description", "type": "string", "required": True},
            {"name": "url", "type": "string", "required": True},
            {"name": "method", "type": "string", "required": False},
            {"name": "headers", "type": "object", "required": False},
            {"name": "read_only", "type": "boolean", "required": False},
            {"name": "requires_approval", "type": "boolean", "required": False},
        ],
        "returns": "新 MCP 工具定义",
    },
    "call_custom_mcp_tool": {
        "arguments": [
            {"name": "tool_id", "type": "string", "required": True},
            {"name": "arguments", "type": "object", "required": True},
        ],
        "returns": "被调用工具的状态码和响应内容",
    },
    "create_skill": {
        "arguments": [
            {"name": "name", "type": "string", "required": True},
            {"name": "display_name", "type": "string", "required": True},
            {"name": "description", "type": "string", "required": True},
            {"name": "content", "type": "string", "required": True},
        ],
        "returns": "新 Skill 定义",
    },
    "update_skill": {
        "arguments": [
            {"name": "skill_id", "type": "string", "required": True},
            {"name": "content", "type": "string", "required": True},
        ],
        "returns": "更新后的 Skill",
    },
}


def _report_graph_agent_manifest() -> dict[str, Any]:
    skill_content = (
        REPORT_SKILL_PATH.read_text(encoding="utf-8")
        if REPORT_SKILL_PATH.exists()
        else ""
    )
    tools = [
        {
            **tool,
            "agent_keys": [REPORT_AGENT_KEY],
            "capability_group": (
                "review"
                if "review" in tool["name"]
                else "analysis"
                if any(
                    token in tool["name"]
                    for token in ("entities", "assertions", "timeline", "subgraph")
                )
                else "report"
            ),
            "built_in": True,
            "locked": True,
            **TOOL_INPUT_DETAILS.get(tool["name"], {}),
            "qualifiedName": f"mcp__marine_ingestion__{tool['name']}",
        }
        for tool in MCP_TOOLS
        if tool_allowed_for_profile(tool["name"], "message-graph-extraction")
    ]
    return {
        "id": REPORT_AGENT_KEY,
        "agent_key": REPORT_AGENT_KEY,
        "agent_type": "message-graph",
        "tool_profile": "message-graph-extraction",
        "agent_profiles": {REPORT_AGENT_KEY: AGENT_PROFILES[REPORT_AGENT_KEY]},
        "name": "报文图谱 Agent",
        "description": (
            "展示优先抽取规则，导入 TXT、MD、DOCX、PDF 和用户规则文件，"
            "抽取国家、舰船装备、阵地、移动事件与 AIS 航迹，并核验证据和同步状态。"
        ),
        "preset": {
            "mode": "harness",
            "maxToolSteps": AGENT_MAX_TOOL_ROUNDS,
            "toolResultMode": "bounded",
            "permissionProfile": "workspace-write",
            "writePolicy": "requires-explicit-user-intent",
        },
        "mcp": {
            "serverName": "marine_ingestion",
            "protocol": "MCP",
            "transports": ["stream", "streamable-http"],
            "endpoint": AGENT_MCP_URL,
            "configured": True,
        },
        "skill": {
            "name": "message-graph-extraction",
            "displayName": "报文知识与事件图谱抽取",
            "path": str(REPORT_SKILL_PATH),
            "loaded": bool(skill_content),
            "built_in": True,
            "locked": True,
            "custom": [],
        },
        "permissions": {
            "allowedFileRoots": [
                root
                for root in os.getenv(
                    "MCP_ALLOWED_ROOTS",
                    str(PROJECT_DIR),
                ).split(os.pathsep)
                if root.strip()
            ],
            "automaticSchemaCreation": False,
            "writeToolsRequireApproval": True,
        },
        "workflow": [
            "检查用户规则版本和平台默认抽取方案",
            "检查报文附件或文件路径",
            "读取报文图谱能力与现有报文任务",
            "表格文件必须先由用户明确选择射击公告或通用军事表格，再调用 ingest_report_file 传 table_type",
            "提交 report_graph_standard；仅在用户明确指定时传 rule_profile_id，否则使用 Agent 默认规则",
            "查询抽取状态和原文证据",
            "审核实体、关系事实和事件",
            "检查 Outbox 与图投影同步",
        ],
        "tools": tools,
    }


def get_agent_manifest(
    db=None,
    agent_key: str = AGENT_KEY,
) -> dict[str, Any]:
    if agent_key == REPORT_AGENT_KEY:
        return _report_graph_agent_manifest()
    skill_content = (
        SKILL_PATH.read_text(encoding="utf-8") if SKILL_PATH.exists() else ""
    )
    custom_tools = []
    custom_skills = []
    if db is not None:
        from .models import McpToolDefinition, SkillDefinition

        custom_tools = [
            {
                "id": tool.id,
                "name": tool.name,
                "display_name": tool.display_name,
                "description": tool.description,
                "read_only": tool.read_only,
                "requires_approval": tool.requires_approval,
                "tool_type": tool.tool_type,
                "config": public_source_config(tool.config),
                "enabled": tool.enabled,
                "built_in": False,
                "locked": False,
            }
            for tool in ordered_models(
                db,
                select(McpToolDefinition),
                model=McpToolDefinition,
                order_by=(McpToolDefinition.created_at.asc(),),
            )
        ]
        custom_skills = [
            {
                "id": skill.id,
                "name": skill.name,
                "display_name": skill.display_name,
                "description": skill.description,
                "enabled": skill.enabled,
                "built_in": False,
                "locked": False,
            }
            for skill in ordered_models(
                db,
                select(SkillDefinition),
                model=SkillDefinition,
                order_by=(SkillDefinition.created_at.asc(),),
            )
        ]
    return {
        "id": AGENT_KEY,
        "agent_key": AGENT_KEY,
        "agent_type": AGENT_TYPE,
        "tool_profile": TOOL_PROFILE,
        "agent_profiles": {AGENT_KEY: AGENT_PROFILES[AGENT_KEY]},
        "name": "多源数据入库 Agent",
        "description": "在用户授权范围内检查数据、选择管线、调用 MCP 工具并核验入库结果。",
        "preset": {
            "mode": "harness",
            "maxToolSteps": AGENT_MAX_TOOL_ROUNDS,
            "toolResultMode": "bounded",
            "permissionProfile": "workspace-write",
            "writePolicy": "requires-explicit-user-intent",
        },
        "mcp": {
            "serverName": "marine_ingestion",
            "protocol": "MCP",
            "transports": ["stdio", "streamable-http"],
            "endpoint": AGENT_MCP_URL,
            "configured": True,
        },
        "skill": {
            "name": "multisource-ingestion",
            "displayName": "多源数据入库",
            "path": str(SKILL_PATH),
            "loaded": bool(skill_content),
            "built_in": True,
            "locked": True,
            "custom": custom_skills,
        },
        "dsh": {
            "configPath": str(DSH_CONFIG_PATH),
            "clientPackage": "@deepseek-ai/dsh-mcp-client",
            "toolPrefix": "mcp__marine_ingestion__",
        },
        "permissions": {
            "allowedFileRoots": [
                root
                for root in os.getenv(
                    "MCP_ALLOWED_ROOTS",
                    str(PROJECT_DIR),
                ).split(os.pathsep)
                if root.strip()
            ],
            "automaticSchemaCreation": False,
            "automaticDatasetCreation": False,
            "writeToolsRequireApproval": True,
        },
        "workflow": [
            "连接 MCP 并发现工具",
            "检查存储落点",
            "一次检查全部附件并预览 Sheet",
            "按表格、文档、媒体分组并复用类别管线",
            "解析用户明确指定的数据集，必要时提出创建建议",
            "生成并展示批次计划，等待一次确认",
            "批量创建缺失数据集并执行入库",
            "逐文件、逐 Sheet 核验结果",
            "按需配置数据源路由和自动扫描",
        ],
        "tools": [
            {
                **tool,
                "agent_keys": [AGENT_KEY],
                "capability_group": (
                    "batch"
                    if any(token in tool["name"] for token in ("batch", "attachments"))
                    else "source"
                    if "source" in tool["name"]
                    else "dataset"
                    if "dataset" in tool["name"]
                    else "ingestion"
                ),
                "built_in": True,
                "locked": True,
                **TOOL_INPUT_DETAILS.get(tool["name"], {}),
                "qualifiedName": f"mcp__marine_ingestion__{tool['name']}",
            }
            for tool in MCP_TOOLS
            if tool_allowed_for_profile(tool["name"], TOOL_PROFILE)
        ]
        + custom_tools,
    }


def get_skill_content(
    db=None,
    agent_key: str = AGENT_KEY,
) -> dict[str, Any]:
    if agent_key == REPORT_AGENT_KEY:
        return {
            "name": "message-graph-extraction",
            "path": str(REPORT_SKILL_PATH),
            "content": (
                REPORT_SKILL_PATH.read_text(encoding="utf-8")
                if REPORT_SKILL_PATH.exists()
                else ""
            ),
            "loaded": REPORT_SKILL_PATH.exists(),
            "built_in": True,
            "locked": True,
            "custom": [],
        }
    if not SKILL_PATH.exists():
        return {
            "name": "multisource-ingestion",
            "path": str(SKILL_PATH),
            "content": "",
            "loaded": False,
        }
    result = {
        "name": "multisource-ingestion",
        "path": str(SKILL_PATH),
        "content": SKILL_PATH.read_text(encoding="utf-8"),
        "loaded": True,
        "built_in": True,
        "locked": True,
    }
    if db is not None:
        from .models import SkillDefinition

        result["custom"] = [
            {
                "id": skill.id,
                "name": skill.name,
                "display_name": skill.display_name,
                "description": skill.description,
                "content": skill.content,
                "enabled": skill.enabled,
                "built_in": False,
                "locked": False,
            }
            for skill in ordered_models(
                db,
                select(SkillDefinition),
                model=SkillDefinition,
                order_by=(SkillDefinition.created_at.asc(),),
            )
        ]
    return result
