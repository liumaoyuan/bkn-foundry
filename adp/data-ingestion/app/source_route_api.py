from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from .agent_batch_service import serialize_source, serialize_source_route
from .database import get_db
from .models import DataSource, DataSourceRoute
from .schemas import SourceRouteBatchCreate, SourceRoutePlanRequest
from .source_routing import (
    create_source_routes,
    inspect_source_catalog,
    plan_source_routes,
    route_template_details,
    source_routes,
)


router = APIRouter(prefix="/api", tags=["source-routes"])


@router.get("/sources/{source_id}")
def get_source(
    source_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    return serialize_source(source)


@router.get("/sources/{source_id}/catalog")
def source_catalog(
    source_id: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=100, ge=1, le=500),
    q: str = Query(default="", max_length=500),
    kind: str = Query(default="", max_length=64),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    try:
        return inspect_source_catalog(
            source,
            page=page,
            page_size=page_size,
            q=q,
            kind=kind,
        )
    except PermissionError as error:
        raise HTTPException(status_code=403, detail=str(error)) from error
    except (ValueError, FileNotFoundError) as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"数据源目录读取失败：{type(error).__name__}: {error}",
        ) from error


@router.get("/sources/{source_id}/tables")
def source_tables(
    source_id: str,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=100, ge=1, le=500),
    q: str = Query(default="", max_length=500),
    kind: str = Query(default="", max_length=64),
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    return source_catalog(
        source_id,
        page=page,
        page_size=page_size,
        q=q,
        kind=kind,
        db=db,
    )


@router.get("/source-routes")
def list_source_routes(
    source_id: str = Query(min_length=1),
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    if db.get(DataSource, source_id) is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    return [serialize_source_route(route) for route in source_routes(db, source_id)]


@router.post("/source-routes/plan")
def plan_routes(
    payload: SourceRoutePlanRequest,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, payload.source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    try:
        return plan_source_routes(db, source=source, routes=payload.routes)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@router.post("/source-routes")
def create_routes(
    payload: SourceRouteBatchCreate,
    db: Session = Depends(get_db),
) -> list[dict[str, Any]]:
    source = db.get(DataSource, payload.source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    try:
        routes = create_source_routes(db, source=source, routes=payload.routes)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    return [serialize_source_route(route) for route in routes]


@router.delete("/source-routes/{route_id}", status_code=204)
def delete_route(
    route_id: str,
    db: Session = Depends(get_db),
) -> Response:
    route = db.scalar(
        select(DataSourceRoute).where(DataSourceRoute.id == route_id)
    )
    if route is None:
        raise HTTPException(status_code=404, detail="路由不存在")
    db.delete(route)
    db.commit()
    return Response(status_code=204)


@router.post("/sources/{source_id}/ingestion-plan")
def plan_source_ingestion(
    source_id: str,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(status_code=404, detail="数据源不存在")
    routes = source_routes(db, source_id)
    if not routes:
        raise HTTPException(status_code=409, detail="请先为用户配置数据源路由")
    invalid_routes = []
    for route in routes:
        details = route_template_details(
            route.template_code,
            file_type=str((route.match or {}).get("file_type") or ""),
            dataset=route.dataset,
        )
        if details["compatibility_status"] in {
            "missing",
            "disabled",
            "incompatible",
        }:
            invalid_routes.append(
                f"{route.signature}: {details['compatibility_message']}"
            )
    if invalid_routes:
        raise HTTPException(
            status_code=400,
            detail="数据源路由校验失败：" + "；".join(invalid_routes),
        )
    scan_type = {
        "upload": "local",
        "local_dir": "local",
        "ftp": "ftp",
        "sftp": "sftp",
        "mysql": "database",
        "postgres": "database",
        "postgresql": "database",
        "api": "api",
    }.get(source.source_type)
    if not scan_type:
        raise HTTPException(status_code=400, detail="该数据源类型暂不支持扫描")
    return {
        "source": serialize_source(source),
        "scan_type": scan_type,
        "routing_mode": "routes",
        "routes": [serialize_source_route(route) for route in routes],
        "requires_user_approval": True,
        "warnings": (
            []
            if len(routes) > 1
            else ["当前仅配置了一条路由，混合类型文件可能无法匹配目标数据集"]
        ),
    }
