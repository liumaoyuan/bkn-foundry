from __future__ import annotations

import io
import json
import mimetypes
import os
import time
from pathlib import Path
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.auth.provider import AccessToken, TokenVerifier
from mcp.server.auth.settings import AuthSettings

from .auth import check_permission, introspect_token
from .config import (
    INTERNAL_SERVICE_TOKEN,
    MCP_ALLOWED_ROOTS,
    MCP_API_URL,
    MCP_AUTH_ENABLED,
    MCP_RESOURCE_URL,
    OAUTH_ISSUER_URL,
)
from .schemas import BatchGroupSpec, SourceRouteSpec


SERVER_INSTRUCTIONS = """
本服务把多源数据接入平台暴露为 MCP 工具。处理入库请求时，先检查全部附件，
按表格、文档和媒体分组，并为每组解析用户明确指定的目标数据集。多文件请求
必须先生成批量计划并等待用户确认，再执行批次。Excel 必须按 Sheet 拆分。
所有写入工具都需要人工批准。不要自行猜测文件路径、数据集 ID 或数据源 ID，
也不要在工具参数中填写数据空间 ID，服务端会使用当前会话的数据空间。
也不要在无匹配路由时把混合文件写入同一数据集。
报文图谱只向用户展示数据空间、物理数据库和图谱库名称，不展示或索要内部 graph_id。
存储位置由 Agent 页面选择并确认；写工具调用后由系统审批卡完成人工批准。
""".strip()


class OpenBKNTokenVerifier(TokenVerifier):
    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            subject, client_id = await introspect_token(token)
            if not await check_permission(subject, "mcp_execute"):
                return None
        except Exception:
            return None
        return AccessToken(
            token=token,
            client_id=client_id or subject,
            scopes=["data_ingestion:mcp_execute"],
            subject=subject,
            resource=MCP_RESOURCE_URL,
        )


auth_settings = (
    AuthSettings(
        issuer_url=OAUTH_ISSUER_URL,
        resource_server_url=MCP_RESOURCE_URL,
        validate_token_resource=False,
    )
    if MCP_AUTH_ENABLED
    else None
)

mcp = FastMCP(
    name="marine_ingestion",
    instructions=SERVER_INSTRUCTIONS,
    host=os.getenv("MCP_HOST", "127.0.0.1"),
    port=int(os.getenv("MCP_PORT", "8010")),
    streamable_http_path=os.getenv("MCP_HTTP_PATH", "/mcp"),
    auth=auth_settings,
    token_verifier=OpenBKNTokenVerifier() if auth_settings else None,
)


def _request(
    method: str,
    path: str,
    *,
    timeout: float = 60.0,
    **kwargs: Any,
) -> Any:
    with httpx.Client(base_url=MCP_API_URL, timeout=timeout) as client:
        headers = dict(kwargs.pop("headers", {}))
        if INTERNAL_SERVICE_TOKEN:
            headers["x-data-ingestion-internal-token"] = INTERNAL_SERVICE_TOKEN
        actor_subject = os.getenv(
            "DATA_INGESTION_ACTOR_SUBJECT",
            "",
        ).strip()
        if actor_subject:
            headers["x-data-ingestion-actor-subject"] = actor_subject
        actor_access_token = os.getenv(
            "DATA_INGESTION_ACTOR_ACCESS_TOKEN",
            "",
        ).strip()
        if actor_access_token:
            headers["x-data-ingestion-actor-access-token"] = actor_access_token
        headers["x-data-ingestion-space"] = os.getenv(
            "DATA_INGESTION_SPACE_ID",
            "default",
        )
        headers["x-data-ingestion-graph"] = os.getenv(
            "DATA_INGESTION_GRAPH_ID",
            "default",
        )
        session_id = os.getenv("DATA_INGESTION_AGENT_SESSION_ID", "").strip()
        if session_id:
            headers["x-data-ingestion-agent-session-id"] = session_id
        response = client.request(method, path, headers=headers, **kwargs)
    if response.is_error:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise RuntimeError(f"入库 API 返回 {response.status_code}：{detail}")
    return response.json()


def _allowed_path(file_path: str) -> Path:
    path = Path(file_path).expanduser().resolve(strict=True)
    roots = [
        Path(root).expanduser().resolve() for root in MCP_ALLOWED_ROOTS if root.strip()
    ]
    if not roots or not any(path.is_relative_to(root) for root in roots):
        raise PermissionError(
            "文件不在 MCP_ALLOWED_ROOTS 允许的目录内："
            + os.pathsep.join(str(root) for root in roots)
        )
    if not path.is_file():
        raise ValueError("file_path 必须指向文件")
    return path


def _inspect_upload(filename: str, content: bytes) -> dict[str, Any]:
    media_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    return _request(
        "POST",
        "/api/uploads/inspect",
        files={"file": (filename, content, media_type)},
    )


@mcp.tool()
def api_health() -> dict[str, Any]:
    """检查入库 API 是否可访问。"""
    return _request("GET", "/api/health", timeout=10)


@mcp.tool()
def storage_info() -> dict[str, Any]:
    """返回数据库、对象存储或本地文件存储的实际配置。"""
    return _request("GET", "/api/storage/info", timeout=10)


@mcp.tool()
def list_datasets(query: str = "") -> list[dict[str, Any]]:
    """列出可写入的数据集，可按名称或描述搜索。"""
    return _request(
        "GET",
        "/api/datasets",
        params={"q": query or None, "targetable": True},
        timeout=15,
    )


@mcp.tool()
def list_tables(dataset_id: str) -> list[dict[str, Any]]:
    """列出指定数据集下的表；多表数据集应先用本工具确认 table_id。"""
    return _request(
        "GET",
        f"/api/datasets/{dataset_id}/tables",
        timeout=20,
    )


@mcp.tool()
def find_dataset_by_name(dataset_ref: str) -> dict[str, Any]:
    """按数据集 ID、精确名称或规范化名称查找，不会自动选择多个候选。"""
    return _request(
        "GET",
        "/api/datasets/resolve",
        params={"ref": dataset_ref, "targetable": True},
        timeout=15,
    )


@mcp.tool()
def get_dataset(dataset_id: str) -> dict[str, Any]:
    """按稳定数据集 ID 读取数据集详情。"""
    return _request("GET", f"/api/datasets/{dataset_id}", timeout=15)


@mcp.tool()
def validate_dataset_name(
    name: str,
    dataset_id: str = "",
) -> dict[str, Any]:
    """在后端校验名称是否合法，以及同一数据空间内是否规范化重名。"""
    return _request(
        "GET",
        "/api/datasets/validate-name",
        params={"name": name, "dataset_id": dataset_id or None},
        timeout=15,
    )


@mcp.tool()
def create_dataset(
    name: str,
    data_type: str = "mixed",
    description: str = "",
    upsert_keys: list[str] | None = None,
    source_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """在用户确认后创建一个数据集，并返回稳定 ID。"""
    return _request(
        "POST",
        "/api/datasets",
        data={
            "name": name,
            "data_type": data_type,
            "description": description,
            "storage_mode": "dedicated",
            "upsert_keys": ",".join(upsert_keys or []),
            "source_metadata": (
                json.dumps(source_metadata, ensure_ascii=False)
                if source_metadata
                else ""
            ),
        },
        timeout=60,
    )


@mcp.tool()
def get_dataset_schema(
    dataset_id: str,
    table_id: str = "",
    sample_size: int = 100,
) -> dict[str, Any]:
    """读取指定数据集抽样推断出的字段结构，供下游功能对接。"""
    if table_id:
        return _request(
            "GET",
            f"/api/datasets/{dataset_id}/tables/{table_id}/schema",
            params={"sample_size": max(1, min(500, sample_size))},
            timeout=30,
        )
    tables = list_tables(dataset_id)
    if len(tables) == 1:
        return _request(
            "GET",
            f"/api/datasets/{dataset_id}/tables/{tables[0]['id']}/schema",
            params={"sample_size": max(1, min(500, sample_size))},
            timeout=30,
        )
    if len(tables) > 1:
        return {
            "dataset_id": dataset_id,
            "requires_table_selection": True,
            "message": "当前数据集包含多张表，请选择 table_id 后重试",
            "tables": tables,
        }
    return _request(
        "GET",
        f"/api/datasets/{dataset_id}/schema",
        params={"sample_size": max(1, min(500, sample_size))},
        timeout=30,
    )


@mcp.tool()
def get_table_schema(
    dataset_id: str,
    table_id: str,
    sample_size: int = 100,
) -> dict[str, Any]:
    """读取指定表的字段结构。"""
    return get_dataset_schema(
        dataset_id,
        table_id=table_id,
        sample_size=sample_size,
    )


@mcp.tool()
def get_dataset_record_changes(
    dataset_id: str,
    cursor: str = "",
    limit: int = 200,
) -> dict[str, Any]:
    """按游标读取新增规范记录；首次调用不传 cursor。"""
    return _request(
        "GET",
        f"/api/datasets/{dataset_id}/records/changes",
        params={
            "cursor": cursor or None,
            "limit": max(1, min(500, limit)),
        },
        timeout=30,
    )


@mcp.tool()
def list_pipeline_templates() -> list[dict[str, Any]]:
    """列出可用入库管线、支持的文件类型和完整阶段。"""
    return _request("GET", "/api/templates", timeout=15)


@mcp.tool()
def list_structured_profiles(query: str = "") -> list[dict[str, Any]]:
    """列出当前数据空间可版本化复用的结构化解析 Profile。"""
    return _request(
        "GET",
        "/api/structured-parse-profiles",
        params={"q": query or None},
        timeout=20,
    )


@mcp.tool()
def get_structured_profile(
    profile_id: str,
    version: int = 0,
) -> dict[str, Any]:
    """读取结构化解析 Profile；version=0 时读取当前激活版本。"""
    return _request(
        "GET",
        f"/api/structured-parse-profiles/{profile_id}",
        params={"version": max(0, int(version))},
        timeout=20,
    )


@mcp.tool()
def inspect_local_file(file_path: str) -> dict[str, Any]:
    """
    预览 MCP 服务所在机器上的文件，不执行入库。
    file_path 必须位于 MCP_ALLOWED_ROOTS 内。
    """
    path = _allowed_path(file_path)
    return _inspect_upload(path.name, path.read_bytes())


@mcp.tool()
def inspect_attachments(attachment_ids: list[str]) -> dict[str, Any]:
    """一次检查当前会话的多个附件，返回预览、Sheet、推荐管线和重复指纹。"""
    return _request(
        "POST",
        "/api/agent/batches/inspect",
        json={"attachment_ids": attachment_ids},
        timeout=120,
    )


@mcp.tool()
def plan_batch_ingestion(
    attachment_ids: list[str],
    groups: list[BatchGroupSpec],
) -> dict[str, Any]:
    """
    生成持久化批量入库计划，不写数据。groups 必须提供 data_type_group、
    template_code、attachment_ids 和 dataset_ref；无匹配数据集时只能给出
    dataset_action=create_dataset 及 dataset_create_spec；已有匹配数据集时使用
    dataset_action=use_existing。
    XML/JSON/JSONL/YAML/TSV 必须使用 structured_standard，且可提供
    structured_profile_id 固定本次 Profile 版本；CSV/Excel 使用 tabular_standard。
    数据空间由当前 MCP 会话自动确定，不要在参数中填写。
    """
    return _request(
        "POST",
        "/api/agent/batches",
        json={
            "attachment_ids": attachment_ids,
            "groups": [group.model_dump(mode="json") for group in groups],
        },
        timeout=120,
    )


@mcp.tool()
def create_datasets_batch(plan_id: str) -> dict[str, Any]:
    """按用户批准的批次计划创建缺失数据集；已有目标数据集不会被替换。"""
    return _request(
        "POST",
        f"/api/agent/batches/{plan_id}/datasets",
        json={},
        timeout=180,
    )


@mcp.tool()
def ingest_batch(plan_id: str) -> dict[str, Any]:
    """执行已批准的批次计划；普通文件与 Excel Sheet 自动使用正确接口。"""
    return _request(
        "POST",
        f"/api/agent/batches/{plan_id}/execute",
        json={},
        timeout=120,
    )


@mcp.tool()
def get_batch_status(
    plan_id: str,
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    """分页读取批次总体进度、逐文件状态、逐 Sheet 状态和关联 run ID。"""
    return _request(
        "GET",
        f"/api/agent/batches/{plan_id}/status",
        params={
            "page": max(1, int(page)),
            "page_size": max(1, min(500, int(page_size))),
        },
        timeout=30,
    )


@mcp.tool()
def retry_batch_items(
    plan_id: str,
    item_ids: list[str] | None = None,
) -> dict[str, Any]:
    """重试批次中的失败项；不传 item_ids 时重试全部失败项。"""
    return _request(
        "POST",
        f"/api/agent/batches/{plan_id}/retry",
        json={"item_ids": item_ids or []},
        timeout=120,
    )


@mcp.tool()
def cancel_batch(plan_id: str) -> dict[str, Any]:
    """取消尚未执行的批次项，正在执行的项会按原有失败隔离规则结束。"""
    return _request(
        "POST",
        f"/api/agent/batches/{plan_id}/cancel",
        json={},
        timeout=30,
    )


@mcp.tool()
def ingest_local_file(
    file_path: str,
    dataset_id: str,
    table_id: str = "",
    template_code: str = "auto",
    source_id: str | None = None,
    resource_key: str = "",
    member_key: str = "",
    structured_profile_id: str = "",
    structured_profile_version: int = 0,
    wait: bool = False,
) -> dict[str, Any]:
    """
    把 MCP 服务所在机器上的文件直接入库。
    先检查文件，template_code=auto 时使用推荐管线；wait=true 时等待全部阶段完成。
    """
    path = _allowed_path(file_path)
    content = path.read_bytes()
    inspection = _inspect_upload(path.name, content)
    resolved_template = (
        inspection["recommended_pipeline"] if template_code == "auto" else template_code
    )
    media_type = inspection["media_type"] or "application/octet-stream"
    data = {
        "dataset_id": dataset_id,
        "template_code": resolved_template,
    }
    if source_id:
        data["source_id"] = source_id
    if table_id:
        data["table_id"] = table_id
    if resource_key:
        data["resource_key"] = resource_key
    if member_key:
        data["member_key"] = member_key
    if structured_profile_id:
        data["structured_profile_id"] = structured_profile_id
        data["structured_profile_version"] = str(
            max(0, int(structured_profile_version))
        )
    endpoint = (
        "/api/runs/excel-sheets" if inspection["file_type"] == "excel" else "/api/runs"
    )
    if inspection["file_type"] == "excel":
        data["sheet_names"] = "[]"
    run = _request(
        "POST",
        endpoint,
        files={"file": (path.name, content, media_type)},
        data=data,
        timeout=300,
    )
    if inspection["file_type"] == "excel":
        items = run.get("items") or []
        if not wait:
            return run
        return {
            "items": [
                {
                    **item,
                    "run": _wait_for_run(item["run"]["id"]),
                }
                for item in items
                if not item.get("duplicate")
            ]
        }
    if not wait:
        return run
    return _wait_for_run(run["id"])


@mcp.tool()
def ingest_text(
    content: str,
    filename: str,
    dataset_id: str,
    table_id: str = "",
    template_code: str = "auto",
    wait: bool = False,
) -> dict[str, Any]:
    """
    直接入库 Agent 提供的小型文本内容，例如 CSV、JSON、Markdown。
    单次最多 10 MB。
    """
    encoded = content.encode("utf-8")
    if len(encoded) > 10 * 1024 * 1024:
        raise ValueError(
            "ingest_text 单次最多写入 10 MB；大文件请使用 ingest_local_file"
        )
    inspection = _inspect_upload(filename, encoded)
    resolved_template = (
        inspection["recommended_pipeline"] if template_code == "auto" else template_code
    )
    data = {
        "dataset_id": dataset_id,
        "template_code": resolved_template,
    }
    if table_id:
        data["table_id"] = table_id
    run = _request(
        "POST",
        "/api/runs",
        files={
            "file": (
                filename,
                io.BytesIO(encoded),
                inspection["media_type"] or "text/plain",
            )
        },
        data=data,
        timeout=300,
    )
    if not wait:
        return run
    return _wait_for_run(run["id"])


@mcp.tool()
def get_ingestion_run(run_id: str) -> dict[str, Any]:
    """读取一次入库任务及其七个阶段的详细状态。"""
    return _request("GET", f"/api/runs/{run_id}", timeout=15)


@mcp.tool()
def query_dataset_records(
    dataset_id: str,
    table_id: str = "",
    page: int = 1,
    page_size: int = 20,
    query: str = "",
) -> dict[str, Any]:
    """分页读取指定数据集的规范记录，可搜索 JSON 内容。"""
    if table_id:
        return _request(
            "GET",
            f"/api/datasets/{dataset_id}/tables/{table_id}/records",
            params={
                "page": max(1, page),
                "page_size": max(1, min(200, page_size)),
                "q": query or None,
            },
            timeout=30,
        )
    tables = list_tables(dataset_id)
    if len(tables) > 1:
        return {
            "dataset_id": dataset_id,
            "requires_table_selection": True,
            "message": "当前数据集包含多张表，请传 table_id 后查询",
            "tables": tables,
        }
    if len(tables) == 1:
        return _request(
            "GET",
            f"/api/datasets/{dataset_id}/tables/{tables[0]['id']}/records",
            params={
                "page": max(1, page),
                "page_size": max(1, min(200, page_size)),
                "q": query or None,
            },
            timeout=30,
        )
    return _request(
        "GET",
        f"/api/datasets/{dataset_id}/records",
        params={
            "page": max(1, page),
            "page_size": max(1, min(200, page_size)),
            "q": query or None,
        },
        timeout=30,
    )


@mcp.tool()
def list_sources() -> list[dict[str, Any]]:
    """列出数据源；返回值自动脱敏，不包含明文密钥。"""
    return _request("GET", "/api/sources", timeout=30)


@mcp.tool()
def get_source(source_id: str) -> dict[str, Any]:
    """按稳定 ID 读取数据源详情。"""
    return _request("GET", f"/api/sources/{source_id}", timeout=20)


@mcp.tool()
def test_source(source_id: str) -> dict[str, Any]:
    """测试已保存数据源的连接并更新连接状态。"""
    return _request(
        "POST",
        f"/api/sources/{source_id}/test",
        json={},
        timeout=120,
    )


@mcp.tool()
def create_source(
    name: str,
    source_type: str,
    config: dict[str, Any],
) -> dict[str, Any]:
    """在用户批准后创建数据源。密钥由后端加密保存，返回值自动脱敏。"""
    return _request(
        "POST",
        "/api/sources",
        json={
            "name": name,
            "source_type": source_type,
            "config": config,
        },
        timeout=60,
    )


@mcp.tool()
def update_source(
    source_id: str,
    name: str = "",
    source_type: str = "",
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """在用户批准后更新数据源；未传字段保持不变。"""
    body: dict[str, Any] = {}
    if name:
        body["name"] = name
    if source_type:
        body["source_type"] = source_type
    if config is not None:
        body["config"] = config
    return _request(
        "PUT",
        f"/api/sources/{source_id}",
        json=body,
        timeout=60,
    )


@mcp.tool()
def list_source_tables(
    source_id: str,
    page: int = 1,
    page_size: int = 100,
    q: str = "",
    kind: str = "",
) -> dict[str, Any]:
    """分页读取数据库表或目录文件，支持搜索、类型筛选和总数。"""
    return _request(
        "GET",
        f"/api/sources/{source_id}/catalog",
        params={
            "page": max(1, int(page)),
            "page_size": max(1, min(500, int(page_size))),
            "q": q,
            "kind": kind,
        },
        timeout=120,
    )


@mcp.tool()
def plan_source_ingestion(source_id: str) -> dict[str, Any]:
    """根据已配置路由生成数据源扫描计划，不创建或执行扫描任务。"""
    return _request(
        "POST",
        f"/api/sources/{source_id}/ingestion-plan",
        json={},
        timeout=60,
    )


@mcp.tool()
def plan_source_routes(
    source_id: str,
    routes: list[SourceRouteSpec],
    page: int = 1,
    page_size: int = 100,
) -> dict[str, Any]:
    """校验并生成数据源到数据集的路由计划，不写入路由。"""
    response = _request(
        "POST",
        "/api/source-routes/plan",
        json={
            "source_id": source_id,
            "routes": [route.model_dump(mode="json") for route in routes],
        },
        timeout=60,
    )
    all_routes = list(response.get("routes") or [])
    normalized_page = max(1, int(page or 1))
    normalized_size = max(1, min(500, int(page_size or 100)))
    start = (normalized_page - 1) * normalized_size
    selected = all_routes[start : start + normalized_size]
    has_more = start + len(selected) < len(all_routes)
    return {
        **response,
        "routes": selected,
        "summary": {
            **dict(response.get("summary") or {}),
            "returned": len(selected),
            "chunked": len(all_routes) > normalized_size,
        },
        "chunk": {
            "page": normalized_page,
            "page_size": normalized_size,
            "total": len(all_routes),
            "has_more": has_more,
            "next_page": normalized_page + 1 if has_more else None,
        },
    }


@mcp.tool()
def create_source_routes(
    source_id: str,
    routes: list[SourceRouteSpec],
) -> dict[str, Any]:
    """在用户确认后保存数据源文件类型或数据库表路由。"""
    created = _request(
        "POST",
        "/api/source-routes",
        json={
            "source_id": source_id,
            "routes": [route.model_dump(mode="json") for route in routes],
        },
        timeout=60,
    )
    items = list(created or [])
    return {
        "created": len(items),
        "items": items[:100],
        "truncated": len(items) > 100,
        "omitted_count": max(0, len(items) - 100),
    }


@mcp.tool()
def get_source_routes(
    source_id: str,
    page: int = 1,
    page_size: int = 100,
) -> dict[str, Any]:
    """分页读取数据源已经配置的路由。"""
    routes = list(
        _request(
            "GET",
            "/api/source-routes",
            params={"source_id": source_id},
            timeout=30,
        )
        or []
    )
    normalized_page = max(1, int(page or 1))
    normalized_size = max(1, min(500, int(page_size or 100)))
    start = (normalized_page - 1) * normalized_size
    selected = routes[start : start + normalized_size]
    has_more = start + len(selected) < len(routes)
    return {
        "items": selected,
        "total": len(routes),
        "page": normalized_page,
        "page_size": normalized_size,
        "has_more": has_more,
        "next_page": normalized_page + 1 if has_more else None,
    }


@mcp.tool()
def list_scan_jobs() -> list[dict[str, Any]]:
    """列出所有定时扫描任务、启用状态和下次执行时间。"""
    return _request("GET", "/api/auto-scan/jobs", timeout=20)


@mcp.tool()
def create_scan_job(
    name: str,
    source_id: str,
    scan_type: str,
    dataset_id: str = "",
    routing_mode: str = "single",
    schedule_type: str = "interval",
    interval_seconds: int = 300,
    schedule_time: str = "02:00",
    weekdays: list[int] | None = None,
    cron_expression: str = "",
    timezone: str = "Asia/Shanghai",
    path: str = "",
    recursive: bool = False,
    file_pattern: str = "*",
    template_code: str = "auto",
) -> dict[str, Any]:
    """创建用户可设定时间的自动扫描任务，支持 interval、daily、weekly、cron。"""
    return _request(
        "POST",
        "/api/auto-scan/jobs",
        json={
            "name": name,
            "source_id": source_id,
            "dataset_id": dataset_id or None,
            "routing_mode": routing_mode,
            "scan_type": scan_type,
            "schedule_type": schedule_type,
            "interval_seconds": interval_seconds,
            "schedule_time": schedule_time,
            "weekdays": weekdays or [],
            "cron_expression": cron_expression,
            "timezone": timezone,
            "path": path,
            "recursive": recursive,
            "file_pattern": file_pattern,
            "template_code": template_code,
            "enabled": True,
        },
        timeout=30,
    )


@mcp.tool()
def get_scan_job(job_id: str) -> dict[str, Any]:
    """读取定时扫描任务的计划、状态和上次运行结果。"""
    return _request("GET", f"/api/auto-scan/jobs/{job_id}", timeout=20)


@mcp.tool()
def run_scan_job_now(job_id: str) -> dict[str, Any]:
    """立即执行已配置的定时扫描任务，并返回扫描后的状态。"""
    return _request(
        "POST",
        f"/api/auto-scan/jobs/{job_id}/run",
        json={},
        timeout=300,
    )


@mcp.tool()
def capability_catalog() -> dict[str, Any]:
    """读取完整能力目录：内置/自定义 MCP 工具、Skill、管线及详细信息。"""
    return {
        "custom_mcp_tools": _request("GET", "/api/capabilities/mcp-tools", timeout=20),
        "custom_skills": _request("GET", "/api/capabilities/skills", timeout=20),
        "pipelines": _request("GET", "/api/templates", timeout=20),
    }


@mcp.tool()
def create_mcp_tool(
    name: str,
    display_name: str,
    description: str,
    url: str,
    method: str = "POST",
    headers: dict[str, str] | None = None,
    read_only: bool = True,
    requires_approval: bool = True,
) -> dict[str, Any]:
    """创建用户 MCP HTTP 工具。url 必须为 http/https，创建后默认进入可用能力目录。"""
    return _request(
        "POST",
        "/api/capabilities/mcp-tools",
        json={
            "name": name,
            "display_name": display_name,
            "description": description,
            "read_only": read_only,
            "requires_approval": requires_approval,
            "tool_type": "http",
            "config": {
                "url": url,
                "method": method,
                "headers": headers or {},
                "timeout_seconds": 30,
            },
            "enabled": True,
        },
        timeout=30,
    )


@mcp.tool()
def call_custom_mcp_tool(
    tool_id: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    """调用用户创建的 MCP HTTP 工具，并把 arguments 作为查询参数或 JSON 请求体。"""
    return _request(
        "POST",
        f"/api/capabilities/mcp-tools/{tool_id}/execute",
        json={"arguments": arguments},
        timeout=300,
    )


@mcp.tool()
def create_skill(
    name: str,
    display_name: str,
    description: str,
    content: str,
) -> dict[str, Any]:
    """创建用户 Skill。content 使用 Markdown，说明适用场景、步骤和工具约束。"""
    return _request(
        "POST",
        "/api/capabilities/skills",
        json={
            "name": name,
            "display_name": display_name,
            "description": description,
            "content": content,
            "enabled": True,
        },
        timeout=30,
    )


@mcp.tool()
def update_skill(
    skill_id: str,
    content: str,
    display_name: str | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    """编辑用户 Skill；内置 Skill 不需要也不允许通过此工具修改。"""
    body: dict[str, Any] = {"content": content}
    if display_name:
        body["display_name"] = display_name
    if description is not None:
        body["description"] = description
    return _request(
        "PUT",
        f"/api/capabilities/skills/{skill_id}",
        json=body,
        timeout=30,
    )


@mcp.tool()
def get_report_graph_storage_target() -> dict[str, Any]:
    """读取本次 Agent 会话将写入的数据空间、物理数据库和图谱库。"""
    space_id = os.getenv("DATA_INGESTION_SPACE_ID", "default").strip() or "default"
    graph_id = os.getenv("DATA_INGESTION_GRAPH_ID", "default").strip() or "default"
    spaces = _request("GET", "/api/spaces", timeout=20)
    collections = _request("GET", "/api/report-graph/graph-collections", timeout=20)
    space = next(
        (item for item in spaces if str(item.get("id") or "") == space_id),
        None,
    )
    graph = next(
        (item for item in collections if str(item.get("id") or "") == graph_id),
        None,
    )
    if space is None:
        raise LookupError("当前数据空间不存在")
    if graph is None:
        raise LookupError("当前图谱库不存在")
    return {
        "space": {
            "name": str(space.get("name") or ""),
            "database_label": str(space.get("database_label") or ""),
        },
        "graph_library": {
            "name": str(graph.get("name") or ""),
            "report_count": int(graph.get("report_count") or 0),
        },
        "storage": {
            "metadata_table": "report_graph_collection",
            "report_tables": "report_graph_report 及关联的 report_graph_* 表",
            "isolation": "不同图谱库中的实体、关系事实和事件独立存储并分别消歧",
        },
        "confirmation_required": True,
    }


@mcp.tool()
def report_graph_capabilities() -> dict[str, Any]:
    """读取报文图谱支持的格式、抽取阶段、审核与图投影能力。"""
    return _request("GET", "/api/report-graph/capabilities", timeout=20)


@mcp.tool()
def report_graph_rules() -> dict[str, Any]:
    """读取 Agent 模式的默认方案和 Agent 用户规则版本，供本次抽取明确选择。"""
    return _request(
        "GET",
        "/api/report-graph/rules",
        params={"mode": "agent"},
        timeout=20,
    )


@mcp.tool()
def upload_report_rule_file(
    file_path: str,
    name: str = "",
) -> dict[str, Any]:
    """保存 Agent 模式用户规则；上传不会自动应用，抽取时需显式传 rule_profile_id。"""
    path = _allowed_path(file_path)
    if path.suffix.lower() not in {
        ".txt",
        ".md",
        ".docx",
        ".pdf",
        ".yaml",
        ".yml",
        ".json",
    }:
        raise ValueError("Agent 抽取规则只接受 TXT、MD、DOCX、PDF、YAML 或 JSON")
    return _request(
        "POST",
        "/api/report-graph/rules",
        files={
            "file": (
                path.name,
                path.read_bytes(),
                mimetypes.guess_type(path.name)[0] or "application/octet-stream",
            )
        },
        data={
            "name": name,
            "rule_mode": "agent",
        },
        timeout=120,
    )


@mcp.tool()
def list_report_graph_reports(
    page: int = 1,
    page_size: int = 20,
    query: str = "",
    status: str = "",
    report_type: str = "",
) -> dict[str, Any]:
    """分页读取当前数据空间的报文抽取任务。"""
    return _request(
        "GET",
        "/api/report-graph/reports",
        params={
            "page": max(1, page),
            "page_size": max(1, min(200, page_size)),
            "q": query or None,
            "status": status or None,
            "report_type": report_type or None,
        },
        timeout=30,
    )


@mcp.tool()
def get_report_graph_report(report_id: str) -> dict[str, Any]:
    """读取一份报文的抽取运行、分块、证据、实体和关系事实。"""
    return _request(
        "GET",
        f"/api/report-graph/reports/{report_id}",
        timeout=30,
    )


@mcp.tool()
def ingest_report_file(
    file_path: str,
    title: str = "",
    document_key: str = "",
    target_report_id: str = "",
    report_type: str = "report",
    issuer: str = "",
    receiver: str = "",
    issued_at: str = "",
    received_at: str = "",
    classification: str = "internal",
    security_scope: str = "default",
    timezone: str = "Asia/Shanghai",
    model_id: str = "",
    model_name: str = "",
    rule_profile_id: str = "",
    table_type: str = "",
    wait: bool = False,
) -> dict[str, Any]:
    """
    把允许目录中的普通报文、射击公告 CSV/Excel/ZIP 或带标注图片提交到
    report_graph_standard。
    目标图谱库由用户在页面确认，并通过当前 Agent 会话内部传递。
    表格文件（CSV/XLSX/XLSM 或表格 ZIP）必须传用户明确选择的 table_type：
    shooting_bulletin 或 spreadsheet_table；不得自动判断，也不得缺省走射击公告。
    使用本次明确选择的 Agent 规则；未选择时使用 Agent 默认规则和平台默认 LLM。
    未指定用户规则时，模型不可用或失败可回退到 Agent 默认规则；
    指定用户规则时不得回退，必须返回失败。
    默认提交后立即返回，抽取在后台队列运行；需要读取最终结果时调用查询工具。
    queued/running 不是失败，不得据此建议重新抽取。
    """
    path = _allowed_path(file_path)
    if path.suffix.lower() not in {
        ".txt",
        ".md",
        ".docx",
        ".pdf",
        ".csv",
        ".xlsx",
        ".xlsm",
        ".zip",
        ".jpg",
        ".jpeg",
        ".png",
        ".webp",
        ".bmp",
        ".tif",
        ".tiff",
    }:
        raise ValueError(
            "报文图谱只接受普通报文、射击公告 CSV/Excel/ZIP 或带标注图片"
        )
    return _request(
        "POST",
        "/api/report-graph/reports",
        files={
            "file": (
                path.name,
                path.read_bytes(),
                mimetypes.guess_type(path.name)[0] or "application/octet-stream",
            )
        },
        data={
            "title": title,
            "document_key": document_key,
            "target_report_id": target_report_id,
            "report_type": report_type,
            "issuer": issuer,
            "receiver": receiver,
            "issued_at": issued_at,
            "received_at": received_at,
            "classification": classification,
            "security_scope": security_scope,
            "timezone": timezone,
            "extraction_mode": "auto",
            "model_id": model_id,
            "model_name": model_name,
            "rule_profile_id": rule_profile_id,
            "table_type": table_type,
            "wait": str(wait).lower(),
        },
        timeout=900 if wait else 120,
    )


@mcp.tool()
def submit_report_extraction_batch(
    items: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    按结构化清单一次提交多份报文。每个 item 至少包含 file_path，可分别指定
    rule_profile_id、table_type、title、target_report_id 和文档时间等字段。
    返回值只含批次摘要和前 20 条提交结果，详情通过 get_bulk_batch_status 分页读取。
    """
    if not items:
        raise ValueError("items 不能为空")
    batch = _request(
        "POST",
        "/api/bulk-batches",
        json={
            "type": "report_extraction",
            "source_type": "agent_manifest",
            "target_type": "report_graph",
            "config": {
                "item_kind": "report_agent_extraction",
                "approval_required": True,
                "total_item_limit": None,
                "append_open": True,
            },
        },
        timeout=30,
    )
    results: list[dict[str, Any]] = []
    accepted = 0
    failed = 0
    for index, item in enumerate(items, start=1):
        try:
            path = _allowed_path(str(item.get("file_path") or ""))
            content = path.read_bytes()
            response = _request(
                "POST",
                "/api/report-graph/reports",
                files={
                    "file": (
                        path.name,
                        content,
                        mimetypes.guess_type(path.name)[0]
                        or "application/octet-stream",
                    )
                },
                data={
                    "title": str(item.get("title") or ""),
                    "target_report_id": str(item.get("target_report_id") or ""),
                    "report_type": str(item.get("report_type") or "report"),
                    "issuer": str(item.get("issuer") or ""),
                    "receiver": str(item.get("receiver") or ""),
                    "issued_at": str(item.get("issued_at") or ""),
                    "received_at": str(item.get("received_at") or ""),
                    "classification": str(
                        item.get("classification") or "internal"
                    ),
                    "security_scope": str(
                        item.get("security_scope") or "default"
                    ),
                    "timezone": str(item.get("timezone") or "Asia/Shanghai"),
                    "model_id": str(item.get("model_id") or ""),
                    "model_name": str(item.get("model_name") or ""),
                    "rule_profile_id": str(item.get("rule_profile_id") or ""),
                    "table_type": str(item.get("table_type") or ""),
                    "bulk_batch_id": str(batch["id"]),
                    "bulk_batch_open": str(index < len(items)),
                },
                timeout=120,
            )
            accepted += 1
            results.append(
                {
                    "index": index,
                    "filename": path.name,
                    "status": response.get("status") or "accepted",
                    "report_id": response.get("report_id") or "",
                    "run_id": response.get("run_id") or "",
                }
            )
        except Exception as error:
            failed += 1
            results.append(
                {
                    "index": index,
                    "filename": str(item.get("filename") or ""),
                    "status": "failed",
                    "error": f"{type(error).__name__}: {error}",
                }
            )
    _request(
        "POST",
        f"/api/bulk-batches/{batch['id']}/seal",
        timeout=30,
    )
    summary = _request(
        "GET",
        f"/api/bulk-batches/{batch['id']}",
        timeout=30,
    )
    return {
        "batch_id": batch["id"],
        "total": len(items),
        "accepted": accepted,
        "failed": failed,
        "batch": summary,
        "sample_items": results[:20],
    }


@mcp.tool()
def get_bulk_batch_status(
    batch_id: str,
    page: int = 1,
    page_size: int = 50,
    status: str = "",
) -> dict[str, Any]:
    """读取批次摘要及分页子项，不把全部任务放入模型上下文。"""
    batch = _request("GET", f"/api/bulk-batches/{batch_id}", timeout=30)
    items = _request(
        "GET",
        f"/api/bulk-batches/{batch_id}/items",
        params={
            "page": max(1, int(page)),
            "page_size": max(1, min(500, int(page_size))),
            "status": status,
        },
        timeout=30,
    )
    return {"batch": batch, **items}


@mcp.tool()
def pause_bulk_batch(batch_id: str) -> dict[str, Any]:
    """请求在安全边界暂停批次。"""
    return _request(
        "POST",
        f"/api/bulk-batches/{batch_id}/pause",
        timeout=30,
    )


@mcp.tool()
def resume_bulk_batch(batch_id: str) -> dict[str, Any]:
    """继续已暂停的批次。"""
    return _request(
        "POST",
        f"/api/bulk-batches/{batch_id}/resume",
        timeout=30,
    )


@mcp.tool()
def cancel_bulk_batch(batch_id: str, reason: str = "") -> dict[str, Any]:
    """取消等待项，并在安全边界停止运行项。"""
    return _request(
        "POST",
        f"/api/bulk-batches/{batch_id}/cancel",
        params={"reason": reason},
        timeout=30,
    )


@mcp.tool()
def retry_bulk_batch(
    batch_id: str,
    item_ids: list[str] | None = None,
) -> dict[str, Any]:
    """重试批次失败项或指定失败子项。"""
    return _request(
        "POST",
        f"/api/bulk-batches/{batch_id}/retry",
        json={"item_ids": item_ids or []},
        timeout=120,
    )


@mcp.tool()
def retry_report_graph_run(run_id: str) -> dict[str, Any]:
    """重试一次失败或需要重新执行的报文抽取运行。"""
    return _request(
        "POST",
        f"/api/report-graph/runs/{run_id}/retry",
        json={},
        timeout=300,
    )


@mcp.tool()
def list_report_graph_entities(
    page: int = 1,
    page_size: int = 20,
    query: str = "",
    entity_type: str = "",
    status: str = "",
) -> dict[str, Any]:
    """分页读取规范实体及其对齐状态和置信度。"""
    return _request(
        "GET",
        "/api/report-graph/entities",
        params={
            "page": max(1, page),
            "page_size": max(1, min(200, page_size)),
            "q": query or None,
            "entity_type": entity_type or None,
            "status": status or None,
        },
        timeout=30,
    )


@mcp.tool()
def list_report_graph_assertions(
    page: int = 1,
    page_size: int = 20,
    predicate: str = "",
    status: str = "",
) -> dict[str, Any]:
    """分页读取关系事实、时间、立场、置信度和图同步状态。"""
    return _request(
        "GET",
        "/api/report-graph/assertions",
        params={
            "page": max(1, page),
            "page_size": max(1, min(200, page_size)),
            "predicate": predicate or None,
            "status": status or None,
        },
        timeout=30,
    )


@mcp.tool()
def get_report_graph_timeline(
    start_at: str = "",
    end_at: str = "",
    limit: int = 200,
) -> dict[str, Any]:
    """读取事件和关系事实规范化后的时间轴。"""
    return _request(
        "GET",
        "/api/report-graph/timeline",
        params={
            "start_at": start_at or None,
            "end_at": end_at or None,
            "limit": max(1, min(500, limit)),
        },
        timeout=30,
    )


@mcp.tool()
def get_report_graph_subgraph(
    entity_id: str,
    hops: int = 2,
    page: int = 1,
    page_size: int = 100,
    include_unreviewed: bool = False,
    mode: str = "canonical",
    evidence_depth: str = "summary",
) -> dict[str, Any]:
    """读取实体的 1 至 3 跳邻域图；默认可在投影不可用时降级读取关系事实。"""
    return _request(
        "GET",
        f"/api/report-graph/entities/{entity_id}/subgraph",
        params={
            "hops": max(1, min(3, hops)),
            "page": max(1, page),
            "page_size": max(1, min(100, page_size)),
            "include_unreviewed": str(include_unreviewed).lower(),
            "mode": mode,
            "evidence_depth": evidence_depth,
        },
        timeout=30,
    )


@mcp.tool()
def get_report_graph_sync() -> dict[str, Any]:
    """读取 Outbox、投影版本、死信队列和同步延迟。"""
    return _request("GET", "/api/report-graph/sync", timeout=30)


@mcp.tool()
def review_report_graph(
    target_type: str,
    target_id: str,
    decision: str,
    reason: str = "",
) -> dict[str, Any]:
    """在人工审批后批准、驳回、发布或撤回实体、关系事实和事件。"""
    return _request(
        "POST",
        "/api/report-graph/reviews",
        json={
            "target_type": target_type,
            "target_id": target_id,
            "decision": decision,
            "reason": reason,
            "correction": {},
        },
        timeout=60,
    )


def _wait_for_run(run_id: str, timeout_seconds: float = 300.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        run = _request("GET", f"/api/runs/{run_id}", timeout=20)
        if run["status"] not in {"queued", "running"}:
            return run
        time.sleep(0.4)
    raise TimeoutError(f"入库任务 {run_id} 在 {timeout_seconds:.0f} 秒内未完成")


def main() -> None:
    transport = os.getenv("MCP_TRANSPORT", "stdio")
    if transport not in {"stdio", "streamable-http"}:
        raise ValueError("MCP_TRANSPORT 只支持 stdio 或 streamable-http")
    mcp.run(transport=transport)


if __name__ == "__main__":
    main()
