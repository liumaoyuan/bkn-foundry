from __future__ import annotations

from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
import json
import os
import threading
import time
from typing import Any

from fastapi import HTTPException, Request
from sqlalchemy import create_engine, event, inspect, select, text, update
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.orm import Session, sessionmaker

from .config import (
    ALLOW_SQLITE_DATABASE,
    APP_ENV,
    CONTROL_DATABASE_CONFIG_PATH,
    DATABASE_URL,
    DATA_INGESTION_DB_MAX_OVERFLOW,
    DATA_INGESTION_DB_POOL_RECYCLE_SECONDS,
    DATA_INGESTION_DB_POOL_SIZE,
    DATA_INGESTION_DB_POOL_TIMEOUT_SECONDS,
    DATA_INGESTION_DB_TOTAL_CONNECTION_BUDGET,
    ENV_DATABASE_URL,
)
from .models import (
    CONTROL_TABLES,
    SPACE_TABLES,
    Base,
    DataSpace,
    McpToolDefinition,
    PipelineTemplate,
    SkillDefinition,
    new_id,
    utc_now,
)
from .publication_context import remember_publication_context_from_request
from .query_safety import ordered_models
from .runtime_metrics import increment, observe_ms
from .secret_store import decrypt_secret, encrypt_secret


DEFAULT_SPACE_ID = "default"
ALLOWED_DATABASE_SCHEMES = {
    "mysql",
    "mariadb",
    "postgresql",
}
SUPPORTED_DATABASE_DRIVERS = {
    "mysql": {"mysql+pymysql"},
    "mariadb": {"mariadb+pymysql"},
    "postgresql": {"postgresql+psycopg"},
}


@dataclass(frozen=True)
class ControlDatabaseStatus:
    configured: bool
    initialized: bool
    source: str
    database_label: str = ""
    error: str = ""


class ControlDatabaseNotInitialized(RuntimeError):
    pass


def _engine_options(database_url: str) -> dict[str, Any]:
    options: dict[str, Any] = {"pool_pre_ping": True}
    if database_url.startswith("sqlite"):
        options["connect_args"] = {"check_same_thread": False}
    else:
        options.update(
            {
                "pool_size": DATA_INGESTION_DB_POOL_SIZE,
                "max_overflow": DATA_INGESTION_DB_MAX_OVERFLOW,
                "pool_timeout": DATA_INGESTION_DB_POOL_TIMEOUT_SECONDS,
                "pool_recycle": DATA_INGESTION_DB_POOL_RECYCLE_SECONDS,
                "pool_use_lifo": True,
            }
        )
    return options


engine: Engine | None = None
SessionLocal = sessionmaker(
    bind=None,
    class_=Session,
    autoflush=False,
    autocommit=False,
    expire_on_commit=False,
)
_control_database_lock = threading.RLock()
_control_database_url = ""
_control_database_source = "uninitialized"
_control_database_initialized = False
_control_database_error = ""
_space_cache_lock = threading.RLock()
_space_initialization_locks: dict[str, threading.RLock] = {}
_space_engine_cache: dict[str, Engine] = {}
_space_session_cache: dict[str, sessionmaker[Session]] = {}
_engine_connection_limits: dict[int, int] = {}
_engine_metrics_registered: set[int] = set()


def _engine_is_sqlite(value: str) -> bool:
    return value.strip().lower().startswith("sqlite")


def _space_initialization_lock(space_id: str) -> threading.RLock:
    with _space_cache_lock:
        lock = _space_initialization_locks.get(space_id)
        if lock is None:
            lock = threading.RLock()
            _space_initialization_locks[space_id] = lock
        return lock


def _build_space_session_factory(
    configured_engine: Engine,
) -> sessionmaker[Session]:
    return sessionmaker(
        bind=configured_engine,
        class_=Session,
        autoflush=False,
        autocommit=False,
        expire_on_commit=False,
    )


def _cache_space_session_factory(
    space_id: str,
    configured_engine: Engine,
) -> sessionmaker[Session]:
    configured_factory = _build_space_session_factory(configured_engine)
    with _space_cache_lock:
        _space_session_cache[space_id] = configured_factory
    return configured_factory


def _configured_connection_budget() -> int:
    with _control_database_lock:
        with _space_cache_lock:
            managed_engines = [engine, *_space_engine_cache.values()]
        return sum(
            limit
            for engine_id, limit in _engine_connection_limits.items()
            if engine_id in {
                id(value)
                for value in managed_engines
                if value is not None
            }
        )


def _calculate_pool_options(
    *,
    desired_pool: int,
    desired_overflow: int,
    used: int,
    budget: int,
) -> tuple[int, int]:
    remaining = max(0, int(budget) - int(used))
    desired_total = max(1, int(desired_pool)) + max(0, int(desired_overflow))
    allowed_total = min(desired_total, remaining)
    if allowed_total <= 0:
        raise RuntimeError(
            "数据入库数据库连接预算已用尽，不能继续创建新的数据空间连接池"
        )
    pool_size = min(max(1, int(desired_pool)), allowed_total)
    max_overflow = max(0, allowed_total - pool_size)
    return pool_size, max_overflow


def _managed_engine_options(database_url: str) -> dict[str, Any]:
    options = _engine_options(database_url)
    if _engine_is_sqlite(database_url):
        return options
    desired_pool = int(options["pool_size"])
    desired_overflow = int(options["max_overflow"])
    with _control_database_lock:
        used = _configured_connection_budget()
    pool_size, max_overflow = _calculate_pool_options(
        desired_pool=desired_pool,
        desired_overflow=desired_overflow,
        used=used,
        budget=DATA_INGESTION_DB_TOTAL_CONNECTION_BUDGET,
    )
    options["pool_size"] = pool_size
    options["max_overflow"] = max_overflow
    return options


def _create_managed_engine(database_url: str) -> Engine:
    options = _managed_engine_options(database_url)
    configured_engine = create_engine(database_url, **options)
    if id(configured_engine) not in _engine_metrics_registered:
        @event.listens_for(configured_engine, "checkout")
        def _on_pool_checkout(_dbapi, connection_record, _proxy) -> None:
            connection_record.info["pool_checkout_started"] = time.perf_counter()
            increment("db_pool_checkouts")

        @event.listens_for(configured_engine, "checkin")
        def _on_pool_checkin(_dbapi, connection_record) -> None:
            started = connection_record.info.pop(
                "pool_checkout_started",
                None,
            )
            if started is not None:
                observe_ms(
                    "db_pool_hold_ms",
                    (time.perf_counter() - float(started)) * 1000,
                )

        _engine_metrics_registered.add(id(configured_engine))
    if not _engine_is_sqlite(database_url):
        with _control_database_lock:
            _engine_connection_limits[id(configured_engine)] = int(
                options.get("pool_size", 0)
            ) + int(options.get("max_overflow", 0))
    return configured_engine


def _dispose_managed_engine(configured_engine: Engine | None) -> None:
    if configured_engine is None:
        return
    with _control_database_lock:
        _engine_connection_limits.pop(id(configured_engine), None)
        _engine_metrics_registered.discard(id(configured_engine))
    configured_engine.dispose()


def control_database_status() -> ControlDatabaseStatus:
    return ControlDatabaseStatus(
        configured=bool(_control_database_url),
        initialized=_control_database_initialized,
        source=_control_database_source,
        database_label=(
            database_label(_control_database_url) if _control_database_url else ""
        ),
        error=_control_database_error,
    )


def database_pool_snapshot() -> dict[str, Any]:
    """Return bounded, non-blocking pool gauges for runtime diagnostics."""
    engines: list[tuple[str, Engine]] = []
    with _control_database_lock:
        if engine is not None:
            engines.append(("control", engine))
        engines.extend(
            (f"space:{space_id}", value)
            for space_id, value in list(_space_engine_cache.items())
        )
    result: dict[str, Any] = {"pools": {}}
    total_checked_out = 0
    total_size = 0
    total_overflow = 0
    for name, current_engine in engines:
        pool = current_engine.pool
        checked_out = (
            int(pool.checkedout())
            if hasattr(pool, "checkedout")
            else 0
        )
        size = int(pool.size()) if hasattr(pool, "size") else 0
        overflow = int(pool.overflow()) if hasattr(pool, "overflow") else 0
        total_checked_out += checked_out
        total_size += size
        total_overflow += overflow
        result["pools"][name] = {
            "checked_out": checked_out,
            "pool_size": size,
            "overflow": overflow,
            "status": str(pool.status()),
        }
    result.update(
        {
            "checked_out": total_checked_out,
            "pool_size": total_size,
            "overflow": total_overflow,
            "connection_budget": DATA_INGESTION_DB_TOTAL_CONNECTION_BUDGET,
            "configured_capacity": _configured_connection_budget(),
            "pool_size_per_engine": DATA_INGESTION_DB_POOL_SIZE,
            "max_overflow_per_engine": DATA_INGESTION_DB_MAX_OVERFLOW,
        }
    )
    return result


def control_database_url() -> str:
    return _control_database_url


def configure_control_database(
    database_url: str,
    *,
    source: str,
    persist: bool = False,
) -> None:
    """Replace the control database engine without restarting the service."""
    value = validate_database_url(database_url)
    candidate = _create_managed_engine(value)
    with _control_database_lock:
        global engine, _control_database_url
        global _control_database_source, _control_database_initialized
        global _control_database_error
        previous = engine
        engine = candidate
        _control_database_url = value
        _control_database_source = source
        _control_database_initialized = False
        _control_database_error = ""
        SessionLocal.configure(bind=candidate)
        if persist:
            persist_control_database_config(value)
        if previous is not None and previous is not candidate:
            _dispose_managed_engine(previous)


def reset_control_database() -> None:
    """Return to the uninitialized state, primarily for recovery and tests."""
    with _control_database_lock:
        global engine, _control_database_url
        global _control_database_source, _control_database_initialized
        global _control_database_error
        previous = engine
        engine = None
        _control_database_url = ""
        _control_database_source = "uninitialized"
        _control_database_initialized = False
        _control_database_error = ""
        SessionLocal.configure(bind=None)
        with _space_cache_lock:
            space_engines = list(_space_engine_cache.values())
            _space_engine_cache.clear()
            _space_session_cache.clear()
        for configured_engine in space_engines:
            configured_engine.dispose()
        if previous is not None:
            _dispose_managed_engine(previous)


def require_control_database() -> Engine:
    if engine is None:
        raise ControlDatabaseNotInitialized("数据入库控制库尚未初始化")
    return engine


def require_initialized_control_database() -> None:
    status = control_database_status()
    if not status.configured or not status.initialized:
        raise HTTPException(
            status_code=503,
            detail="数据入库控制库尚未初始化",
        )


def create_control_schema(database_engine: Engine) -> None:
    Base.metadata.create_all(bind=database_engine, tables=CONTROL_TABLES)


def create_space_schema(database_engine: Engine) -> None:
    from .report_graph import models as _report_graph_models  # noqa: F401

    tables = list(SPACE_TABLES)
    known = {table.name for table in tables}
    tables.extend(
        table
        for table in Base.metadata.sorted_tables
        if table.name.startswith("report_graph_")
        and table.name not in known
    )
    Base.metadata.create_all(bind=database_engine, tables=tables)


def _ensure_control_resource_name_uniqueness(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if not inspector.has_table("data_spaces"):
        return
    columns = {column["name"] for column in inspector.get_columns("data_spaces")}
    with target_engine.begin() as connection:
        if "name_normalized" not in columns:
            connection.execute(
                text(
                    "ALTER TABLE data_spaces ADD COLUMN "
                    "name_normalized VARCHAR(160) NOT NULL DEFAULT ''"
                )
            )
    from .dataset_naming import normalize_resource_name

    with target_engine.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT id, name FROM data_spaces "
                "WHERE name_normalized IS NULL OR name_normalized = ''"
            )
        ).mappings().all()
        for row in rows:
            connection.execute(
                text(
                    "UPDATE data_spaces SET name_normalized = :normalized "
                    "WHERE id = :space_id"
                ),
                {
                    "normalized": normalize_resource_name(row["name"]),
                    "space_id": row["id"],
                },
            )
        duplicates = connection.execute(
            text(
                "SELECT name_normalized, COUNT(*) AS total "
                "FROM data_spaces GROUP BY name_normalized "
                "HAVING COUNT(*) > 1"
            )
        ).mappings().all()
        for duplicate in duplicates:
            duplicate_rows = connection.execute(
                text(
                    "SELECT id FROM data_spaces "
                    "WHERE name_normalized = :normalized "
                    "ORDER BY created_at, id"
                ),
                {"normalized": duplicate["name_normalized"]},
            ).scalars().all()
            for duplicate_id in duplicate_rows[1:]:
                replacement = (
                    f"{duplicate['name_normalized']}::{duplicate_id}"
                )[:160]
                connection.execute(
                    text(
                        "UPDATE data_spaces SET name_normalized = :normalized "
                        "WHERE id = :space_id"
                    ),
                    {
                        "normalized": replacement,
                        "space_id": duplicate_id,
                    },
                )

    with target_engine.begin() as connection:
        refreshed = inspect(target_engine)
        unique_sets = {
            tuple(item.get("column_names") or ())
            for item in refreshed.get_unique_constraints("data_spaces")
        }
        if ("name_normalized",) not in unique_sets:
            index_names = {
                item["name"] for item in refreshed.get_indexes("data_spaces")
            }
            if "ux_data_spaces_name_normalized" not in index_names:
                connection.execute(
                    text(
                        "CREATE UNIQUE INDEX ux_data_spaces_name_normalized "
                        "ON data_spaces (name_normalized)"
                    )
                )


def load_pipeline_template(
    template_code: str,
    *,
    enabled_only: bool = False,
) -> PipelineTemplate | None:
    from .seed import TEMPLATES

    if template_code not in {item["code"] for item in TEMPLATES}:
        return None
    db = SessionLocal()
    try:
        query = select(PipelineTemplate).where(PipelineTemplate.code == template_code)
        if enabled_only:
            query = query.where(PipelineTemplate.enabled.is_(True))
        return db.scalar(query)
    finally:
        db.close()


def persist_control_database_config(database_url: str) -> None:
    path = CONTROL_DATABASE_CONFIG_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": 1,
        "source": "user",
        "database_url_encrypted": encrypt_secret(database_url),
        "database_label": database_label(database_url),
        "created_at": datetime.now(UTC).isoformat(),
    }
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    try:
        os.chmod(temporary, 0o600)
    except OSError:
        pass
    try:
        os.replace(temporary, path)
    except OSError:
        # Some Windows workspace sandboxes reject replacing files in managed
        # temporary directories even though writing the target is permitted.
        path.write_text(temporary.read_text(encoding="utf-8"), encoding="utf-8")
        temporary.unlink(missing_ok=True)


def load_persisted_control_database_config() -> str:
    path = CONTROL_DATABASE_CONFIG_PATH
    if not path.is_file():
        return ""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError("控制库配置文件无法读取") from error
    if not isinstance(payload, dict):
        raise ValueError("控制库配置文件格式无效")
    encrypted = str(payload.get("database_url_encrypted") or "").strip()
    if not encrypted:
        raise ValueError("控制库配置文件缺少数据库连接信息")
    try:
        database_url = decrypt_secret(encrypted)
    except Exception as error:
        raise ValueError("控制库连接信息无法解密") from error
    return validate_database_url(database_url)


def _configure_control_database_from_environment() -> None:
    global _control_database_error
    if ENV_DATABASE_URL:
        configure_control_database(ENV_DATABASE_URL, source="environment")
        return
    try:
        persisted_url = load_persisted_control_database_config()
    except ValueError as error:
        _control_database_error = str(error)
        return
    if persisted_url:
        configure_control_database(persisted_url, source="user")
        return
    if DATABASE_URL:
        configure_control_database(DATABASE_URL, source="development")


def init_database() -> None:
    configured_engine = require_control_database()
    create_control_schema(configured_engine)
    _ensure_control_resource_name_uniqueness(configured_engine)
    _ensure_instance_mount_columns(configured_engine)
    _ensure_instance_mount_content_target_unique(configured_engine)
    from .data_source_service import migrate_plaintext_mcp_headers
    from .seed import seed_pipeline_templates

    control_db = SessionLocal()
    try:
        seed_pipeline_templates(control_db)
        migrate_plaintext_mcp_headers(control_db)
    finally:
        control_db.close()
    _ensure_default_space()
    global _control_database_initialized, _control_database_error
    _control_database_initialized = True
    for space in list_data_spaces():
        try:
            space_engine = initialize_space_database(space)
            _ensure_dataset_storage_columns(space_engine)
            _ensure_ingestion_columns(space_engine)
            _ensure_dataset_table_columns(space_engine)
            _ensure_instance_mount_columns(space_engine)
            from .data_source_service import (
                migrate_plaintext_source_headers,
            )
            from .models import (
                AgentSession,
                utc_now,
            )
            from .agent_batch_service import (
                recover_interrupted_batch_plans,
            )
            from .bulk_batch_service import (
                recover_interrupted_bulk_batches,
            )
            from .report_graph.service import (
                recover_interrupted_extraction_runs,
                repair_informational_report_statuses,
                repair_legacy_iso_range_assertion_times,
            )
            from .report_graph.temporal_coalescing import (
                coalesce_space_assertions,
            )
            from .report_graph.rules import migrate_rule_profile_modes
            from .ingestion_service import (
                backfill_dataset_versions,
                repair_excel_sheet_informational_warnings,
            )
            from .dataset_service import merge_legacy_excel_sheet_datasets

            space_db = session_factory_for_space(space.id)()
            try:
                migrate_plaintext_source_headers(space_db)
                migrate_rule_profile_modes(space_db, space_id=space.id)
                recover_interrupted_batch_plans(space_db)
                recover_interrupted_bulk_batches(
                    space_db,
                    space_id=space.id,
                )
                recover_interrupted_extraction_runs(space_db)
                repair_informational_report_statuses(space_db)
                repair_legacy_iso_range_assertion_times(space_db)
                coalesce_space_assertions(space_db, space_id=space.id)
                backfill_dataset_versions(space_db)
                repair_excel_sheet_informational_warnings(space_db)
                merge_legacy_excel_sheet_datasets(space_db)
                space_db.query(AgentSession).filter(
                    AgentSession.status == "running"
                ).update(
                    {
                        AgentSession.status: "failed",
                        AgentSession.updated_at: utc_now(),
                    },
                    synchronize_session=False,
                )
                space_db.commit()
            finally:
                space_db.close()
            _set_space_status(space.id, "ready")
        except Exception as error:
            _set_space_status(space.id, "error", _safe_error(error))
    _migrate_legacy_platform_metadata()
    _backfill_instance_mount_table_ids()
    _backfill_instance_mount_content_fingerprints()
    _control_database_error = ""


def initialize_control_database_for_worker() -> None:
    """Initialize control metadata in a standalone worker process.

    Batch workers are separate processes. They need the control schema and
    seeded platform metadata, but must not run startup recovery for the batch
    they were spawned to execute.
    """
    configured_engine = require_control_database()
    create_control_schema(configured_engine)
    _ensure_control_resource_name_uniqueness(configured_engine)
    _ensure_instance_mount_columns(configured_engine)
    _ensure_instance_mount_content_target_unique(configured_engine)
    from .data_source_service import migrate_plaintext_mcp_headers
    from .seed import seed_pipeline_templates

    control_db = SessionLocal()
    try:
        seed_pipeline_templates(control_db)
        migrate_plaintext_mcp_headers(control_db)
    finally:
        control_db.close()
    global _control_database_initialized, _control_database_error
    _control_database_initialized = True
    _control_database_error = ""


def _ensure_default_space() -> None:
    # Production must not silently choose a database for the user. The
    # built-in space is kept only for isolated test fixtures.
    if APP_ENV != "test":
        return
    database_url = control_database_url()
    db = SessionLocal()
    try:
        if db.get(DataSpace, DEFAULT_SPACE_ID) is not None:
            return
        db.add(
            DataSpace(
                id=DEFAULT_SPACE_ID,
                name="默认数据空间",
                slug=DEFAULT_SPACE_ID,
                database_url_encrypted=encrypt_secret(database_url),
                database_label=database_label(database_url),
                is_default=True,
                status="ready",
            )
        )
        db.commit()
    finally:
        db.close()


def database_label(database_url: str) -> str:
    try:
        value = make_url(database_url)
        backend = value.get_backend_name()
        database = value.database or ""
        if backend == "sqlite":
            return f"sqlite:{database}"
        host = value.host or ""
        port = f":{value.port}" if value.port else ""
        return f"{backend}://{host}{port}/{database}"
    except Exception:
        return database_url.split("+", 1)[0]


def validate_database_url(database_url: str) -> str:
    value = database_url.strip()
    try:
        parsed = make_url(value)
    except ArgumentError as error:
        raise ValueError("数据库连接地址格式无效") from error
    backend = parsed.get_backend_name()
    if backend == "sqlite":
        if APP_ENV == "test" and ALLOW_SQLITE_DATABASE:
            return value
        raise ValueError("SQLite 仅用于内部测试，运行环境不支持 SQLite")
    if backend not in ALLOWED_DATABASE_SCHEMES:
        raise ValueError("仅支持 MySQL、MariaDB 或 PostgreSQL")
    if parsed.drivername not in SUPPORTED_DATABASE_DRIVERS[backend]:
        expected = "、".join(sorted(SUPPORTED_DATABASE_DRIVERS[backend]))
        raise ValueError(f"{backend} 必须使用 {expected} 驱动")
    return value


def _space_database_url(space: DataSpace) -> str:
    if space.id == DEFAULT_SPACE_ID:
        return control_database_url()
    return decrypt_secret(space.database_url_encrypted)


def connect_space_database(space: DataSpace) -> Engine:
    """Connect to a space without changing its schema.

    Connection checks must not require DDL privileges. Some deployments use a
    pre-provisioned runtime account whose only permission is to read and write
    the tables that an administrator created.
    """
    with _space_initialization_lock(space.id):
        with _space_cache_lock:
            configured_engine = _space_engine_cache.get(space.id)
        if configured_engine is None:
            database_url = _space_database_url(space)
            candidate = _create_managed_engine(database_url)
            with _space_cache_lock:
                configured_engine = _space_engine_cache.get(space.id)
                if configured_engine is None:
                    _space_engine_cache[space.id] = candidate
                    configured_engine = candidate
                else:
                    _dispose_managed_engine(candidate)
        try:
            with configured_engine.connect() as connection:
                connection.execute(text("SELECT 1"))
        except Exception:
            invalidate_space_cache(space.id)
            raise
        return configured_engine


def initialize_space_database(space: DataSpace) -> Engine:
    with _space_initialization_lock(space.id):
        with _space_cache_lock:
            cached_factory = _space_session_cache.get(space.id)
            cached_engine = _space_engine_cache.get(space.id)
        if cached_factory is not None and cached_engine is not None:
            try:
                with cached_engine.connect() as connection:
                    connection.execute(text("SELECT 1"))
            except Exception:
                invalidate_space_cache(space.id)
                raise
            if space.status != "ready" or space.last_error:
                _set_space_status(space.id, "ready")
            return cached_engine
        configured_engine = connect_space_database(space)
        try:
            create_space_schema(configured_engine)
            _ensure_report_graph_columns(configured_engine)
            _ensure_auto_scan_columns(configured_engine)
            _ensure_agent_session_columns(configured_engine)
            _ensure_agent_message_columns(configured_engine)
            _ensure_agent_approval_columns(configured_engine)
            _ensure_dataset_storage_columns(configured_engine)
            _ensure_ingestion_columns(configured_engine)
            _ensure_dataset_table_columns(configured_engine)
            _ensure_instance_mount_columns(configured_engine)
            _ensure_instance_mount_content_target_unique(configured_engine)
            from .dataset_table_service import backfill_dataset_tables

            with Session(configured_engine) as migration_db:
                backfill_dataset_tables(
                    migration_db,
                    space_id=space.id,
                )
        except Exception:
            # A failed migration can leave a partially cached engine and make
            # the next request appear healthy even though the schema is broken.
            invalidate_space_cache(space.id)
            raise
        _cache_space_session_factory(space.id, configured_engine)
        if space.status != "ready" or space.last_error:
            _set_space_status(space.id, "ready")
        return configured_engine


def _migrate_legacy_platform_metadata() -> None:
    """Move platform definitions out of legacy per-space schemas into control."""
    from .models import InstanceMount, InstanceMountSource
    from .seed import TEMPLATES

    control_db = SessionLocal()
    try:
        builtin_template_codes = {item["code"] for item in TEMPLATES}
        existing_template_codes = set(
            control_db.scalars(
                select(PipelineTemplate.code).where(
                    PipelineTemplate.code.in_(builtin_template_codes)
                )
            ).all()
        )
        existing_tool_names = set(
            control_db.scalars(select(McpToolDefinition.name)).all()
        )
        existing_skill_names = set(
            control_db.scalars(select(SkillDefinition.name)).all()
        )
        for space in list_data_spaces():
            space_engine = _space_engine_cache.get(space.id)
            if space_engine is None:
                continue
            names = set(inspect(space_engine).get_table_names())
            space_db = Session(space_engine)
            try:
                if "pipeline_templates" in names:
                    for item in space_db.scalars(select(PipelineTemplate)).all():
                        if (
                            item.code not in builtin_template_codes
                            or item.code in existing_template_codes
                        ):
                            continue
                        control_db.add(
                            PipelineTemplate(
                                code=item.code,
                                name=item.name,
                                description=item.description,
                                supported_types=item.supported_types,
                                steps=item.steps,
                                enabled=item.enabled,
                                created_at=item.created_at,
                            )
                        )
                        existing_template_codes.add(item.code)
                if "mcp_tool_definitions" in names:
                    for item in space_db.scalars(select(McpToolDefinition)).all():
                        if item.name in existing_tool_names:
                            continue
                        control_db.add(
                            McpToolDefinition(
                                name=item.name,
                                display_name=item.display_name,
                                description=item.description,
                                read_only=item.read_only,
                                requires_approval=item.requires_approval,
                                tool_type=item.tool_type,
                                config=item.config,
                                enabled=item.enabled,
                                created_at=item.created_at,
                                updated_at=item.updated_at,
                            )
                        )
                        existing_tool_names.add(item.name)
                if "skill_definitions" in names:
                    for item in space_db.scalars(select(SkillDefinition)).all():
                        if item.name in existing_skill_names:
                            continue
                        control_db.add(
                            SkillDefinition(
                                name=item.name,
                                display_name=item.display_name,
                                description=item.description,
                                content=item.content,
                                enabled=item.enabled,
                                created_at=item.created_at,
                                updated_at=item.updated_at,
                            )
                        )
                        existing_skill_names.add(item.name)
                if "instance_mounts" in names:
                    for item in space_db.scalars(select(InstanceMount)).all():
                        if control_db.get(InstanceMount, item.id) is not None:
                            continue
                        control_db.add(
                            InstanceMount(
                                **{
                                    column.key: getattr(item, column.key)
                                    for column in InstanceMount.__table__.columns
                                }
                            )
                        )
                if "instance_mount_sources" in names:
                    for item in space_db.scalars(select(InstanceMountSource)).all():
                        if (
                            control_db.get(InstanceMountSource, item.id) is not None
                            or control_db.get(InstanceMount, item.mount_id) is None
                        ):
                            continue
                        control_db.add(
                            InstanceMountSource(
                                **{
                                    column.key: getattr(item, column.key)
                                    for column in InstanceMountSource.__table__.columns
                                }
                            )
                        )
            finally:
                space_db.close()
        control_db.commit()
    except Exception:
        control_db.rollback()
        raise
    finally:
        control_db.close()


def session_factory_for_space(
    space_reference: str | None,
) -> sessionmaker[Session]:
    reference = (space_reference or "").strip()
    if not reference:
        raise ValueError("必须选择数据空间")
    space = resolve_data_space(reference)
    with _space_initialization_lock(space.id):
        with _space_cache_lock:
            cached = _space_session_cache.get(space.id)
            configured_engine = _space_engine_cache.get(space.id)
        if cached is not None:
            if space.status != "ready" or space.last_error:
                try:
                    if configured_engine is None:
                        raise RuntimeError("数据空间连接缓存缺失")
                    with configured_engine.connect() as connection:
                        connection.execute(text("SELECT 1"))
                except Exception as error:
                    invalidate_space_cache(space.id)
                    _set_space_status(space.id, "error", _safe_error(error))
                    raise
                _set_space_status(space.id, "ready")
            return cached

        # Re-read after waiting for another request's initialization so
        # concurrent first loads share one migration/backfill pass.
        refreshed_space = resolve_data_space(reference)
        with _space_cache_lock:
            cached = _space_session_cache.get(refreshed_space.id)
        if cached is not None:
            return cached
        try:
            configured_engine = initialize_space_database(refreshed_space)
        except Exception as error:
            invalidate_space_cache(refreshed_space.id)
            _set_space_status(
                refreshed_space.id,
                "error",
                _safe_error(error),
            )
            raise
        with _space_cache_lock:
            cached = _space_session_cache.get(refreshed_space.id)
        return cached or _cache_space_session_factory(
            refreshed_space.id,
            configured_engine,
        )


def session_for_space(space_reference: str | None = None) -> Session:
    return session_factory_for_space(space_reference)()


def resolve_data_space(space_reference: str | None) -> DataSpace:
    reference = (space_reference or "").strip()
    if not reference:
        raise LookupError("请选择数据空间")
    require_initialized_control_database()
    db = SessionLocal()
    try:
        space = db.get(DataSpace, reference)
        if space is None:
            space = (
                db.query(DataSpace).filter(DataSpace.slug == reference).one_or_none()
            )
        if space is None:
            raise LookupError("数据空间不存在")
        return space
    finally:
        db.close()


def list_data_spaces() -> list[DataSpace]:
    require_initialized_control_database()
    db = SessionLocal()
    try:
        return list(
            db.query(DataSpace)
            .order_by(DataSpace.is_default.desc(), DataSpace.name.asc())
            .all()
        )
    finally:
        db.close()


def current_space_id(request: Request) -> str:
    space_id = str(getattr(request.state, "data_space_id", "")).strip()
    if not space_id:
        raise HTTPException(status_code=400, detail="请选择数据空间")
    return space_id


def invalidate_space_cache(space_id: str) -> None:
    with _space_initialization_lock(space_id):
        with _space_cache_lock:
            configured_engine = _space_engine_cache.pop(space_id, None)
            _space_session_cache.pop(space_id, None)
        if configured_engine is not None:
            _dispose_managed_engine(configured_engine)


def _set_space_status(space_id: str, status: str, error: str = "") -> None:
    db = SessionLocal()
    try:
        space = db.get(DataSpace, space_id)
        if space is None:
            return
        space.status = status
        space.last_error = error
        db.commit()
    finally:
        db.close()


def _safe_error(error: Exception) -> str:
    digest = sha256(str(error).encode("utf-8")).hexdigest()[:12]
    return f"{type(error).__name__} [ref={digest}]"


def _ensure_auto_scan_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "auto_scan_jobs" not in inspector.get_table_names():
        return
    columns = {
        column["name"]: column for column in inspector.get_columns("auto_scan_jobs")
    }
    existing = set(columns)
    dialect = target_engine.dialect.name
    json_type = "JSON" if dialect != "sqlite" else "TEXT"
    definitions = {
        "routing_mode": "VARCHAR(24) NOT NULL DEFAULT 'single'",
        "schedule_type": "VARCHAR(24) NOT NULL DEFAULT 'interval'",
        "schedule_time": "VARCHAR(5) NOT NULL DEFAULT '02:00'",
        "weekdays": f"{json_type} NULL",
        "cron_expression": "VARCHAR(160) NOT NULL DEFAULT ''",
        "timezone": "VARCHAR(80) NOT NULL DEFAULT 'Asia/Shanghai'",
    }
    with target_engine.begin() as connection:
        for column, definition in definitions.items():
            if column not in existing:
                connection.execute(
                    text(f"ALTER TABLE auto_scan_jobs ADD COLUMN {column} {definition}")
                )
        connection.execute(
            text(
                "UPDATE auto_scan_jobs SET "
                "routing_mode = COALESCE(routing_mode, 'single'), "
                "schedule_type = COALESCE(schedule_type, 'interval'), "
                "schedule_time = COALESCE(schedule_time, '02:00'), "
                "weekdays = COALESCE(weekdays, '[]'), "
                "cron_expression = COALESCE(cron_expression, ''), "
                "timezone = COALESCE(timezone, 'Asia/Shanghai')"
            )
        )
        dataset_column = columns.get("dataset_id") or {}
        if dataset_column.get("nullable") is False and target_engine.dialect.name in {
            "mysql",
            "mariadb",
        }:
            connection.execute(
                text(
                    "ALTER TABLE auto_scan_jobs "
                    "MODIFY COLUMN dataset_id VARCHAR(32) NULL"
                )
            )
        elif (
            dataset_column.get("nullable") is False
            and target_engine.dialect.name == "postgresql"
        ):
            connection.execute(
                text("ALTER TABLE auto_scan_jobs ALTER COLUMN dataset_id DROP NOT NULL")
            )


def _ensure_report_graph_columns(target_engine: Engine) -> None:
    """Add report-graph columns introduced after the initial schema."""
    from .report_graph.models import (
        Entity,
        FactRevision,
        ReportDerivedState,
        ReportGraphCollectionVersion,
    )

    FactRevision.__table__.create(bind=target_engine, checkfirst=True)
    ReportDerivedState.__table__.create(bind=target_engine, checkfirst=True)
    ReportGraphCollectionVersion.__table__.create(bind=target_engine, checkfirst=True)
    inspector = inspect(target_engine)
    entity_columns_before = (
        {
            column["name"]
            for column in inspector.get_columns("report_graph_entity")
        }
        if inspector.has_table("report_graph_entity")
        else set()
    )
    entity_manual_flag_added = (
        inspector.has_table("report_graph_entity")
        and "is_manual" not in entity_columns_before
    )
    additions = (
        (
            "report_graph_collection",
            "is_default",
            "BOOLEAN NOT NULL DEFAULT FALSE",
            "FALSE",
        ),
        (
            "report_graph_collection",
            "name_normalized",
            "VARCHAR(200) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_collection",
            "lifecycle_status",
            "VARCHAR(24) NOT NULL DEFAULT 'active'",
            "'active'",
        ),
        (
            "report_graph_collection",
            "current_version_number",
            "INTEGER NOT NULL DEFAULT 1",
            "1",
        ),
        (
            "report_graph_collection",
            "deleted_at",
            "DATETIME NULL",
            "NULL",
        ),
        (
            "report_graph_collection",
            "deleted_by",
            "VARCHAR(128) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_collection",
            "delete_reason",
            "VARCHAR(1000) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_report",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_report",
            "document_key",
            "VARCHAR(64) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_report_version",
            "status",
            "VARCHAR(24) NOT NULL DEFAULT 'active'",
            "'active'",
        ),
        (
            "report_graph_report_version",
            "activated_at",
            "DATETIME NULL",
            "NULL",
        ),
        (
            "report_graph_entity",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity",
            "is_manual",
            "BOOLEAN NOT NULL DEFAULT FALSE",
            "FALSE",
        ),
        (
            "report_graph_entity_alias",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_event",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_assertion",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_assertion",
            "fact_key",
            "VARCHAR(64) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_assertion",
            "revision_no",
            "INTEGER NOT NULL DEFAULT 1",
            "1",
        ),
        (
            "report_graph_assertion",
            "validity_state",
            "VARCHAR(24) NOT NULL DEFAULT 'unknown'",
            "'unknown'",
        ),
        (
            "report_graph_assertion",
            "time_precision",
            "VARCHAR(24) NOT NULL DEFAULT 'unknown'",
            "'unknown'",
        ),
        (
            "report_graph_assertion",
            "asserted_at",
            "DATETIME NULL",
            "created_at",
        ),
        (
            "report_graph_assertion",
            "superseded_at",
            "DATETIME NULL",
            "NULL",
        ),
        (
            "report_graph_event",
            "revision_no",
            "INTEGER NOT NULL DEFAULT 1",
            "1",
        ),
        (
            "report_graph_event",
            "validity_state",
            "VARCHAR(24) NOT NULL DEFAULT 'unknown'",
            "'unknown'",
        ),
        (
            "report_graph_event",
            "time_precision",
            "VARCHAR(24) NOT NULL DEFAULT 'unknown'",
            "'unknown'",
        ),
        (
            "report_graph_event",
            "asserted_at",
            "DATETIME NULL",
            "created_at",
        ),
        (
            "report_graph_event",
            "superseded_at",
            "DATETIME NULL",
            "NULL",
        ),
        (
            "report_graph_event_alignment",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity_resolution_candidate",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity_resolution_decision",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity_merge_history",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity_split_history",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_entity_mention",
            "attributes_json",
            "JSON NULL",
            "'{}'",
        ),
        (
            "report_graph_event",
            "attributes_json",
            "JSON NULL",
            "'{}'",
        ),
        (
            "report_graph_derived_state",
            "input_fact_versions",
            "JSON NOT NULL",
            "'{}'",
        ),
        (
            "report_graph_outbox",
            "projection_version",
            "VARCHAR(64) NOT NULL DEFAULT 'live'",
            "'live'",
        ),
        (
            "report_graph_outbox",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_sync_state",
            "projection_version",
            "VARCHAR(64) NOT NULL DEFAULT 'live'",
            "'live'",
        ),
        (
            "report_graph_sync_state",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_dead_letter",
            "projection_version",
            "VARCHAR(64) NOT NULL DEFAULT 'live'",
            "'live'",
        ),
        (
            "report_graph_dead_letter",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_projection_version",
            "resource_id",
            "VARCHAR(160) NOT NULL DEFAULT ''",
            "''",
        ),
        (
            "report_graph_projection_version",
            "graph_id",
            "VARCHAR(32) NOT NULL DEFAULT 'default'",
            "'default'",
        ),
        (
            "report_graph_projection_version",
            "storage_version",
            "VARCHAR(64) NOT NULL DEFAULT ''",
            "''",
        ),
    )
    with target_engine.begin() as connection:
        for (
            table_name,
            column_name,
            column_type,
            default_sql,
        ) in additions:
            if not inspector.has_table(table_name):
                continue
            columns = {column["name"] for column in inspector.get_columns(table_name)}
            if column_name in columns:
                continue
            connection.execute(
                text(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}")
            )
            connection.execute(
                text(
                    f"UPDATE {table_name} SET {column_name} = {default_sql} "
                    f"WHERE {column_name} IS NULL"
                )
            )
        if inspector.has_table("report_graph_collection"):
            from .dataset_naming import normalize_resource_name

            collection_names = connection.execute(
                text(
                    "SELECT id, name FROM report_graph_collection "
                    "WHERE name_normalized IS NULL OR name_normalized = ''"
                )
            ).mappings().all()
            for item in collection_names:
                connection.execute(
                    text(
                        "UPDATE report_graph_collection "
                        "SET name_normalized = :normalized WHERE id = :graph_id"
                    ),
                    {
                        "normalized": normalize_resource_name(item["name"]),
                        "graph_id": item["id"],
                    },
                )
            duplicate_names = connection.execute(
                text(
                    "SELECT space_id, name_normalized, COUNT(*) AS total "
                    "FROM report_graph_collection "
                    "GROUP BY space_id, name_normalized "
                    "HAVING COUNT(*) > 1"
                )
            ).mappings().all()
            for duplicate_name in duplicate_names:
                rows = connection.execute(
                    text(
                        "SELECT id FROM report_graph_collection "
                        "WHERE space_id = :space_id "
                        "AND name_normalized = :normalized "
                        "ORDER BY created_at, id"
                    ),
                    {
                        "space_id": duplicate_name["space_id"],
                        "normalized": duplicate_name["name_normalized"],
                    },
                ).scalars().all()
                for duplicate_id in rows[1:]:
                    replacement = (
                        f"{duplicate_name['name_normalized']}::{duplicate_id}"
                    )[:200]
                    connection.execute(
                        text(
                            "UPDATE report_graph_collection "
                            "SET name_normalized = :normalized WHERE id = :graph_id"
                        ),
                        {
                            "normalized": replacement,
                            "graph_id": duplicate_id,
                        },
                    )
            refreshed = inspect(target_engine)
            unique_sets = {
                tuple(item.get("column_names") or ())
                for item in refreshed.get_unique_constraints(
                    "report_graph_collection"
                )
            }
            if ("space_id", "name_normalized") not in unique_sets:
                index_names = {
                    item["name"]
                    for item in refreshed.get_indexes("report_graph_collection")
                }
                if (
                    "uq_report_graph_collection_normalized_name"
                    not in index_names
                ):
                    connection.execute(
                        text(
                            "CREATE UNIQUE INDEX "
                            "uq_report_graph_collection_normalized_name "
                            "ON report_graph_collection "
                            "(space_id, name_normalized)"
                        )
                    )
        if entity_manual_flag_added:
            manual_entity_ids = list(
                connection.scalars(
                    select(Entity.id).where(
                        Entity.attributes_json["_manual"].as_boolean().is_(True)
                    )
                ).all()
            )
            if manual_entity_ids:
                connection.execute(
                    update(Entity)
                    .where(Entity.id.in_(manual_entity_ids))
                    .values(is_manual=True)
                )
        if inspector.has_table("report_graph_entity"):
            entity_index_names = {
                item["name"]
                for item in inspector.get_indexes("report_graph_entity")
            }
            if "ix_report_graph_entity_space_manual" not in entity_index_names:
                connection.execute(
                    text(
                        "CREATE INDEX ix_report_graph_entity_space_manual "
                        "ON report_graph_entity (space_id, graph_id, is_manual)"
                    )
                )
        if inspector.has_table("report_graph_collection"):
            collections = connection.execute(
                text(
                    "SELECT id, space_id, name, description, status, is_default, "
                    "created_by, lifecycle_status, current_version_number, "
                    "created_at, updated_at "
                    "FROM report_graph_collection"
                )
            ).mappings().all()
            for collection in collections:
                version_number = int(collection["current_version_number"] or 1)
                exists = connection.execute(
                    text(
                        "SELECT 1 FROM report_graph_collection_version "
                        "WHERE space_id = :space_id AND graph_id = :graph_id "
                        "AND version_number = :version_number LIMIT 1"
                    ),
                    {
                        "space_id": collection["space_id"],
                        "graph_id": collection["id"],
                        "version_number": version_number,
                    },
                ).first()
                if exists:
                    continue
                snapshot = {
                    "id": collection["id"],
                    "space_id": collection["space_id"],
                    "name": collection["name"],
                    "description": collection["description"] or "",
                    "status": collection["status"] or "active",
                    "lifecycle_status": collection["lifecycle_status"] or "active",
                    "current_version_number": version_number,
                    "is_default": bool(collection["is_default"]),
                    "created_by": collection["created_by"] or "",
                }
                connection.execute(
                    text(
                        "INSERT INTO report_graph_collection_version "
                        "(id, space_id, graph_id, version_number, operation_type, "
                        "lifecycle_status, reason, actor, snapshot_json, created_at) "
                        "VALUES (:id, :space_id, :graph_id, :version_number, "
                        "'create_collection', :lifecycle_status, '', :actor, "
                        ":snapshot_json, :created_at)"
                    ),
                    {
                        "id": new_id(),
                        "space_id": collection["space_id"],
                        "graph_id": collection["id"],
                        "version_number": version_number,
                        "lifecycle_status": collection["lifecycle_status"] or "active",
                        "actor": collection["created_by"] or "system",
                        "snapshot_json": json.dumps(snapshot, ensure_ascii=False),
                        "created_at": collection["created_at"] or utc_now(),
                    },
                )
        if inspector.has_table("report_graph_assertion"):
            connection.execute(
                text(
                    "UPDATE report_graph_assertion SET fact_key = assertion_key "
                    "WHERE fact_key IS NULL OR fact_key = ''"
                )
            )
        if inspector.has_table("report_graph_projection_version"):
            rows = connection.execute(
                text(
                    "SELECT id, graph_id, version "
                    "FROM report_graph_projection_version "
                    "WHERE storage_version IS NULL OR storage_version = ''"
                )
            ).all()
            for projection_id, graph_id, version in rows:
                storage_version = (
                    "live"
                    if (graph_id or "default") == "default"
                    and (version or "live") == "live"
                    else "pv-"
                    + sha256(
                        f"{graph_id or 'default'}\0{version or 'live'}".encode(
                            "utf-8"
                        )
                    ).hexdigest()[:16]
                )
                connection.execute(
                    text(
                        "UPDATE report_graph_projection_version "
                        "SET storage_version = :storage_version "
                        "WHERE id = :projection_id"
                    ),
                    {
                        "storage_version": storage_version,
                        "projection_id": projection_id,
                    },
                )
        if inspector.has_table("report_graph_report") and inspector.has_table(
            "report_graph_collection"
        ):
            now = datetime.now(UTC).replace(tzinfo=None)
            space_ids = [
                str(row[0])
                for row in connection.execute(
                    text("SELECT DISTINCT space_id FROM report_graph_report")
                ).all()
                if row[0]
            ]
            for space_id in space_ids:
                connection.execute(
                    text(
                        "INSERT INTO report_graph_collection "
                        "(id, space_id, name, name_normalized, description, status, lifecycle_status, "
                        "current_version_number, is_default, created_by, deleted_by, "
                        "delete_reason, created_at, updated_at) "
                        "SELECT :id, :space_id, :name, :name_normalized, :description, 'active', 'active', "
                        "1, TRUE, 'system', '', '', :created_at, :updated_at "
                        "WHERE NOT EXISTS ("
                        "SELECT 1 FROM report_graph_collection WHERE space_id = :space_id"
                        ")"
                    ),
                    {
                        "id": "default",
                        "space_id": space_id,
                        "name": "默认图谱",
                        "name_normalized": normalize_resource_name("默认图谱"),
                        "description": "升级前已有报文所属的默认图谱库",
                        "created_at": now,
                        "updated_at": now,
                    },
                )
                connection.execute(
                    text(
                        "UPDATE report_graph_report SET graph_id = 'default' "
                        "WHERE space_id = :space_id "
                        "AND (graph_id IS NULL OR graph_id = '')"
                    ),
                    {"space_id": space_id},
                )
                connection.execute(
                    text(
                        "INSERT INTO report_graph_collection_version "
                        "(id, space_id, graph_id, version_number, operation_type, "
                        "lifecycle_status, reason, actor, snapshot_json, created_at) "
                        "SELECT :version_id, :space_id, 'default', 1, "
                        "'create_collection', 'active', '', 'system', :snapshot_json, "
                        ":created_at WHERE NOT EXISTS ("
                        "SELECT 1 FROM report_graph_collection_version "
                        "WHERE space_id = :space_id AND graph_id = 'default' AND "
                        "version_number = 1)"
                    ),
                    {
                        "version_id": new_id(),
                        "space_id": space_id,
                        "snapshot_json": json.dumps(
                            {
                                "id": "default",
                                "space_id": space_id,
                                "name": "默认图谱",
                                "description": "升级前已有报文所属的默认图谱库",
                                "status": "active",
                                "lifecycle_status": "active",
                                "current_version_number": 1,
                                "is_default": True,
                                "created_by": "system",
                            },
                            ensure_ascii=False,
                        ),
                        "created_at": now,
                    },
                )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_entity",
            constraint_name="uq_report_graph_entity_canonical",
            columns=(
                "space_id",
                "graph_id",
                "entity_type",
                "canonical_key",
            ),
        )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_assertion",
            constraint_name="uq_report_graph_assertion_key",
            columns=("space_id", "graph_id", "assertion_key"),
        )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_outbox",
            constraint_name="uq_report_graph_outbox_version",
            columns=(
                "space_id",
                "projection_version",
                "aggregate_type",
                "aggregate_id",
                "version",
            ),
        )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_sync_state",
            constraint_name="uq_report_graph_sync_aggregate",
            columns=(
                "space_id",
                "projection_version",
                "aggregate_type",
                "aggregate_id",
            ),
        )
        _drop_unique_constraint_if_exists(
            connection,
            target_engine,
            table_name="report_graph_projection_version",
            constraint_name="uq_report_graph_projection_space_version",
        )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_projection_version",
            constraint_name="uq_report_graph_projection_space_graph_version",
            columns=("space_id", "graph_id", "version"),
        )
        _ensure_versioned_unique_index(
            connection,
            target_engine,
            table_name="report_graph_projection_version",
            constraint_name="uq_report_graph_projection_storage_version",
            columns=("space_id", "storage_version"),
        )
    report_columns = {
        column["name"]
        for column in inspect(target_engine).get_columns("report_graph_report")
    } if inspect(target_engine).has_table("report_graph_report") else set()
    required_report_columns = {
        "id",
        "space_id",
        "graph_id",
        "current_version_id",
        "document_key",
        "title",
        "classification",
        "security_scope",
        "owner_subject",
        "deleted_at",
        "created_at",
    }
    if required_report_columns.issubset(report_columns):
        from .report_graph.service import backfill_report_document_keys

        with Session(target_engine) as db:
            backfill_report_document_keys(db)
    _backfill_report_graph_fact_revisions(target_engine)


def _backfill_report_graph_fact_revisions(target_engine: Engine) -> None:
    """Idempotently seed revision history for facts created before migration 004."""

    from .report_graph.models import Assertion, FactRevision, ReportEvent
    from .report_graph.revisions import assertion_snapshot, event_snapshot

    inspector = inspect(target_engine)
    required_columns = {
        "report_graph_assertion": {
            "id",
            "space_id",
            "graph_id",
            "subject_entity_id",
            "predicate_id",
            "object_entity_id",
            "event_id",
            "report_version_id",
            "valid_from",
            "valid_to",
            "occurred_at",
            "time_granularity",
            "status",
            "version",
            "revision_no",
            "validity_state",
            "time_precision",
            "asserted_at",
            "superseded_at",
            "created_at",
            "updated_at",
        },
        "report_graph_event": {
            "id",
            "space_id",
            "graph_id",
            "event_type",
            "title",
            "time_start",
            "time_end",
            "time_granularity",
            "status",
            "review_status",
            "version",
            "revision_no",
            "validity_state",
            "time_precision",
            "asserted_at",
            "superseded_at",
            "created_at",
            "updated_at",
        },
    }
    db = Session(target_engine)
    try:
        for model, target_type in (
            (Assertion, "assertion"),
            (ReportEvent, "event"),
        ):
            if not inspector.has_table(model.__tablename__):
                continue
            existing_columns = {
                item["name"]
                for item in inspector.get_columns(model.__tablename__)
            }
            if not required_columns[model.__tablename__].issubset(
                existing_columns
            ):
                continue
            last_id = ""
            while True:
                rows = ordered_models(
                    db,
                    select(model).where(model.id > last_id),
                    model=model,
                    order_by=(model.id.asc(),),
                    limit=500,
                )
                if not rows:
                    break
                row_ids = [row.id for row in rows]
                existing_ids = set(
                    db.scalars(
                        select(FactRevision.target_id).where(
                            FactRevision.target_type == target_type,
                            FactRevision.target_id.in_(row_ids),
                        )
                    ).all()
                )
                event_report_versions: dict[str, str] = {}
                if target_type == "event":
                    for event_id, report_version_id in db.execute(
                        select(
                            Assertion.event_id,
                            Assertion.report_version_id,
                        ).where(Assertion.event_id.in_(row_ids))
                    ).all():
                        if event_id:
                            event_report_versions.setdefault(
                                str(event_id),
                                str(report_version_id or ""),
                            )
                for row in rows:
                    if row.id in existing_ids:
                        continue
                    revision_no = max(1, int(row.revision_no or 1))
                    asserted_at = (
                        row.asserted_at or row.created_at or utc_now()
                    )
                    if target_type == "assertion":
                        snapshot = assertion_snapshot(db, row)
                        valid_from = row.valid_from
                        valid_to = row.valid_to
                        occurred_at = row.occurred_at
                        event_id = row.event_id
                        report_version_id = row.report_version_id
                        status = row.status
                        changed_at = (
                            row.updated_at or row.created_at or utc_now()
                        )
                    else:
                        snapshot = event_snapshot(row)
                        valid_from = row.time_start
                        valid_to = row.time_end
                        occurred_at = row.time_start
                        event_id = row.id
                        report_version_id = event_report_versions.get(
                            row.id,
                            "",
                        )
                        status = row.review_status
                        changed_at = (
                            row.updated_at or row.created_at or utc_now()
                        )
                    db.add(
                        FactRevision(
                            id=new_id(),
                            space_id=row.space_id,
                            graph_id=row.graph_id,
                            target_type=target_type,
                            target_id=row.id,
                            revision_no=revision_no,
                            supersedes_revision_id="",
                            replacement_target_id="",
                            status=status,
                            change_type="backfill",
                            changed_fields=[],
                            valid_from=valid_from,
                            valid_to=valid_to,
                            occurred_at=occurred_at,
                            event_id=event_id,
                            asserted_at=asserted_at,
                            superseded_at=row.superseded_at,
                            changed_at=changed_at,
                            changed_by="system:migration-004",
                            change_reason="升级前已有事实的初始快照",
                            evidence_ids=[],
                            report_version_id=report_version_id,
                            before_snapshot={},
                            after_snapshot=snapshot,
                        )
                    )
                db.commit()
                last_id = rows[-1].id
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _drop_unique_constraint_if_exists(
    connection,
    target_engine: Engine,
    *,
    table_name: str,
    constraint_name: str,
) -> None:
    inspector = inspect(target_engine)
    if not inspector.has_table(table_name):
        return
    names = {
        str(item.get("name") or "")
        for item in inspector.get_unique_constraints(table_name)
    }
    names.update(
        str(item.get("name") or "")
        for item in inspector.get_indexes(table_name)
    )
    if constraint_name not in names:
        return
    dialect = target_engine.dialect.name
    if dialect in {"mysql", "mariadb"}:
        connection.execute(
            text(f"ALTER TABLE {table_name} DROP INDEX {constraint_name}")
        )
    elif dialect == "postgresql":
        connection.execute(
            text(
                f"ALTER TABLE {table_name} "
                f"DROP CONSTRAINT IF EXISTS {constraint_name}"
            )
        )


def _ensure_versioned_unique_index(
    connection,
    target_engine: Engine,
    *,
    table_name: str,
    constraint_name: str,
    columns: tuple[str, ...],
) -> None:
    inspector = inspect(target_engine)
    if not inspector.has_table(table_name):
        return
    existing_columns: tuple[str, ...] = ()
    existing_kind = ""
    for item in inspector.get_unique_constraints(table_name):
        if item.get("name") == constraint_name:
            existing_columns = tuple(item.get("column_names") or ())
            existing_kind = "constraint"
            break
    if not existing_kind:
        for item in inspector.get_indexes(table_name):
            if item.get("name") == constraint_name:
                existing_columns = tuple(item.get("column_names") or ())
                existing_kind = "index"
                break
    if existing_columns == columns:
        return
    if existing_columns:
        if target_engine.dialect.name in {"mysql", "mariadb"}:
            connection.execute(
                text(f"ALTER TABLE {table_name} DROP INDEX {constraint_name}")
            )
        elif (
            target_engine.dialect.name == "postgresql" and existing_kind == "constraint"
        ):
            connection.execute(
                text(f"ALTER TABLE {table_name} DROP CONSTRAINT {constraint_name}")
            )
        elif target_engine.dialect.name == "postgresql":
            connection.execute(text(f"DROP INDEX {constraint_name}"))
        else:
            return
    connection.execute(
        text(
            f"CREATE UNIQUE INDEX {constraint_name} "
            f"ON {table_name} ({', '.join(columns)})"
        )
    )


def _ensure_agent_session_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "agent_sessions" not in inspector.get_table_names():
        return
    existing = {column["name"] for column in inspector.get_columns("agent_sessions")}
    definitions = {
        "owner_id": "VARCHAR(128) NOT NULL DEFAULT ''",
        "graph_id": "VARCHAR(32) NOT NULL DEFAULT 'default'",
        "agent_key": ("VARCHAR(80) NOT NULL DEFAULT 'marine-data-ingestion-agent'"),
        "agent_type": "VARCHAR(80) NOT NULL DEFAULT 'ingestion'",
        "tool_profile": "VARCHAR(80) NOT NULL DEFAULT 'data-ingestion'",
        "approval_profile": ("VARCHAR(80) NOT NULL DEFAULT 'data-ingestion-writes'"),
    }
    with target_engine.begin() as connection:
        for column, definition in definitions.items():
            if column not in existing:
                connection.execute(
                    text(f"ALTER TABLE agent_sessions ADD COLUMN {column} {definition}")
                )
        indexes = {
            item["name"]
            for item in inspect(target_engine).get_indexes("agent_sessions")
        }
        if "ix_agent_sessions_owner_id" not in indexes:
            connection.execute(
                text(
                    "CREATE INDEX ix_agent_sessions_owner_id "
                    "ON agent_sessions (owner_id)"
                )
            )
        if "ix_agent_sessions_agent_key" not in indexes:
            connection.execute(
                text(
                    "CREATE INDEX ix_agent_sessions_agent_key "
                    "ON agent_sessions (agent_key)"
                )
            )
        if "ix_agent_sessions_graph_id" not in indexes:
            connection.execute(
                text(
                    "CREATE INDEX ix_agent_sessions_graph_id "
                    "ON agent_sessions (graph_id)"
                )
            )


def _ensure_agent_message_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "agent_messages" not in inspector.get_table_names():
        return
    existing = {column["name"] for column in inspector.get_columns("agent_messages")}
    json_type = "JSON" if target_engine.dialect.name != "sqlite" else "TEXT"
    with target_engine.begin() as connection:
        if "attachments" not in existing:
            connection.execute(
                text(f"ALTER TABLE agent_messages ADD COLUMN attachments {json_type} NULL")
            )
        if "reasoning_content" not in existing:
            reasoning_type = (
                "LONGTEXT NULL"
                if target_engine.dialect.name in {"mysql", "mariadb"}
                else "TEXT NOT NULL DEFAULT ''"
            )
            connection.execute(
                text(
                    "ALTER TABLE agent_messages "
                    f"ADD COLUMN reasoning_content {reasoning_type}"
                )
            )


def _ensure_agent_approval_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "agent_approvals" not in inspector.get_table_names():
        return
    existing = {column["name"] for column in inspector.get_columns("agent_approvals")}
    if "arguments_encrypted" in existing:
        return
    with target_engine.begin() as connection:
        if target_engine.dialect.name in {"mysql", "mariadb"}:
            connection.execute(
                text(
                    "ALTER TABLE agent_approvals "
                    "ADD COLUMN arguments_encrypted LONGTEXT NULL"
                )
            )
            connection.execute(
                text(
                    "UPDATE agent_approvals "
                    "SET arguments_encrypted = '' "
                    "WHERE arguments_encrypted IS NULL"
                )
            )
            connection.execute(
                text(
                    "ALTER TABLE agent_approvals "
                    "MODIFY COLUMN arguments_encrypted LONGTEXT NOT NULL"
                )
            )
        else:
            connection.execute(
                text(
                    "ALTER TABLE agent_approvals "
                    "ADD COLUMN arguments_encrypted TEXT NOT NULL DEFAULT ''"
                )
            )


def _ensure_dataset_storage_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "datasets" not in inspector.get_table_names():
        return
    existing_columns = {
        column["name"]: column for column in inspector.get_columns("datasets")
    }
    existing = set(existing_columns)
    additions = {
        "name_normalized": "VARCHAR(160) NULL",
        "lifecycle_status": "VARCHAR(24) NOT NULL DEFAULT 'active'",
        "storage_mode": "VARCHAR(24) NOT NULL DEFAULT 'auto'",
        "physical_table": "VARCHAR(80) NOT NULL DEFAULT ''",
        "partition_mode": "VARCHAR(24) NOT NULL DEFAULT ''",
        "upsert_keys": "VARCHAR(1000) NOT NULL DEFAULT '[]'",
        "source_metadata": (
            "JSON NULL" if target_engine.dialect.name != "sqlite" else "TEXT NULL"
        ),
    }
    with target_engine.begin() as connection:
        for column, definition in additions.items():
            if column not in existing:
                connection.execute(
                    text(f"ALTER TABLE datasets ADD COLUMN {column} {definition}")
                )
        if (
            "name_normalized" in existing_columns
            and not existing_columns["name_normalized"].get("nullable", True)
        ):
            if target_engine.dialect.name in {"mysql", "mariadb"}:
                connection.execute(
                    text(
                        "ALTER TABLE datasets MODIFY COLUMN "
                        "name_normalized VARCHAR(160) NULL"
                    )
                )
            elif target_engine.dialect.name == "postgresql":
                connection.execute(
                    text(
                        "ALTER TABLE datasets ALTER COLUMN "
                        "name_normalized DROP NOT NULL"
                    )
                )
        from .dataset_naming import normalize_dataset_name

        rows = (
            connection.execute(
                text(
                    "SELECT id, name FROM datasets "
                "WHERE name_normalized IS NULL OR name_normalized = ''"
                )
            )
            .mappings()
            .all()
        )
        for row in rows:
            normalized = normalize_dataset_name(row["name"])
            connection.execute(
                text(
                    "UPDATE datasets SET name_normalized = :normalized "
                    "WHERE id = :dataset_id"
                ),
                {
                    "normalized": normalized or f"legacy::{row['id']}",
                    "dataset_id": row["id"],
                },
            )
        dataset_names = (
            connection.execute(
                text(
                    "SELECT id, name_normalized FROM datasets "
                    "WHERE name_normalized <> '' "
                    "ORDER BY name_normalized, created_at, id"
                )
            )
            .mappings()
            .all()
        )
        seen_names: set[str] = set()
        for dataset_name in dataset_names:
            normalized_name = str(dataset_name["name_normalized"])
            if normalized_name not in seen_names:
                seen_names.add(normalized_name)
                continue
            # Preserve legacy duplicate rows without blocking startup. The
            # internal normalized value becomes unique while the dataset ID,
            # display name and slug remain unchanged.
            replacement = (
                f"{normalized_name}::{dataset_name['id']}"
            )[:160]
            connection.execute(
                text(
                    "UPDATE datasets SET name_normalized = :normalized "
                    "WHERE id = :dataset_id"
                ),
                {
                    "normalized": replacement,
                    "dataset_id": dataset_name["id"],
                },
            )
            seen_names.add(replacement)
        index_names = {
            item["name"] for item in inspect(target_engine).get_indexes("datasets")
        }
        unique_names = {
            item["name"]
            for item in inspect(target_engine).get_unique_constraints("datasets")
        }
        if "ux_datasets_name_normalized" not in unique_names and (
            "ux_datasets_name_normalized" not in index_names
        ):
            if "ix_datasets_name_normalized" in index_names:
                connection.execute(
                    text("DROP INDEX ix_datasets_name_normalized ON datasets")
                    if target_engine.dialect.name in {"mysql", "mariadb"}
                    else text("DROP INDEX ix_datasets_name_normalized")
                )
            connection.execute(
                text(
                    "CREATE UNIQUE INDEX ux_datasets_name_normalized "
                    "ON datasets (name_normalized)"
                )
            )


def _ensure_ingestion_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    tables = set(inspector.get_table_names())
    json_type = "JSON" if target_engine.dialect.name != "sqlite" else "TEXT"
    additions = {
        "datasets": {
            "current_run_id": "VARCHAR(32) NOT NULL DEFAULT ''",
            "current_version_number": "INTEGER NOT NULL DEFAULT 0",
            "lifecycle_status": "VARCHAR(24) NOT NULL DEFAULT 'active'",
        },
        "dataset_tables": {
            "lifecycle_status": "VARCHAR(24) NOT NULL DEFAULT 'active'",
            "deleted_at": "DATETIME NULL",
        },
        "ingestion_runs": {
            "structured_profile_id": "VARCHAR(64) NOT NULL DEFAULT ''",
            "structured_profile_version": "INTEGER NOT NULL DEFAULT 0",
            "schema_snapshot": f"{json_type} NULL",
            "bulk_batch_id": "VARCHAR(32) NULL",
            "bulk_item_id": "VARCHAR(32) NULL",
            "table_id": "VARCHAR(32) NULL",
            "batch_id": "VARCHAR(32) NULL",
            "updated_count": "INTEGER NOT NULL DEFAULT 0",
            "source_object": "VARCHAR(255) NOT NULL DEFAULT ''",
            "source_context": f"{json_type} NULL",
            "incremental_cursor_before": "VARCHAR(255) NOT NULL DEFAULT ''",
            "incremental_cursor_after": "VARCHAR(255) NOT NULL DEFAULT ''",
            "extraction_status": "VARCHAR(24) NOT NULL DEFAULT ''",
            "quality_metadata": f"{json_type} NULL",
            "dedupe_fingerprint": "VARCHAR(64) NOT NULL DEFAULT ''",
            "pipeline_signature": "VARCHAR(96) NOT NULL DEFAULT ''",
            "resource_key": "VARCHAR(160) NOT NULL DEFAULT ''",
            "member_key": "VARCHAR(160) NOT NULL DEFAULT ''",
            "version_number": "INTEGER NOT NULL DEFAULT 0",
            "dataset_version_number": "INTEGER NOT NULL DEFAULT 0",
            "is_current": "BOOLEAN NOT NULL DEFAULT FALSE",
            "activated_at": "DATETIME NULL",
            "raw_snapshot_path": "TEXT NULL",
            "raw_snapshot_sha256": "VARCHAR(64) NOT NULL DEFAULT ''",
            "raw_row_count": "INTEGER NOT NULL DEFAULT 0",
            "raw_snapshot_status": "VARCHAR(24) NOT NULL DEFAULT ''",
            "restored_from_run_id": "VARCHAR(32) NOT NULL DEFAULT ''",
            "restore_mode": "VARCHAR(24) NOT NULL DEFAULT ''",
            "cancel_requested": "BOOLEAN NOT NULL DEFAULT FALSE",
            "deleted_count": "INTEGER NOT NULL DEFAULT 0",
            "operation_type": "VARCHAR(32) NOT NULL DEFAULT 'ingest'",
            "change_reason": "TEXT NULL",
        },
        "dataset_records": {
            "table_id": "VARCHAR(32) NULL",
            "record_key": "VARCHAR(96) NOT NULL DEFAULT ''",
            "source_id": "VARCHAR(32) NULL",
            "source_object": "VARCHAR(255) NOT NULL DEFAULT ''",
            "source_locator": f"{json_type} NULL",
            "raw_locator": f"{json_type} NULL",
            "is_deleted": "BOOLEAN NOT NULL DEFAULT FALSE",
            "updated_at": "DATETIME NULL",
        },
        "data_quality_checks": {
            "table_id": "VARCHAR(32) NULL",
        },
        "auto_scan_jobs": {
            "target_table_id": "VARCHAR(32) NULL",
            "structured_profile_id": "VARCHAR(64) NOT NULL DEFAULT ''",
            "structured_profile_version": "INTEGER NOT NULL DEFAULT 0",
            "schema_snapshot": f"{json_type} NULL",
        },
        "data_source_routes": {
            "target_table_id": "VARCHAR(32) NULL",
            "matching_strategy": "VARCHAR(24) NOT NULL DEFAULT 'schema_match'",
            "structured_profile_id": "VARCHAR(64) NOT NULL DEFAULT ''",
            "structured_profile_version": "INTEGER NOT NULL DEFAULT 0",
            "schema_snapshot": f"{json_type} NULL",
        },
        "bulk_batch_items": {
            "structured_profile_id": "VARCHAR(64) NOT NULL DEFAULT ''",
            "structured_profile_version": "INTEGER NOT NULL DEFAULT 0",
            "schema_snapshot": f"{json_type} NULL",
        },
        "auto_scan_runs": {
            "table_id": "VARCHAR(32) NOT NULL DEFAULT ''",
            "table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
        },
        "auto_scan_events": {
            "table_id": "VARCHAR(32) NOT NULL DEFAULT ''",
            "table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
            "table_action": "VARCHAR(24) NOT NULL DEFAULT ''",
        },
        "agent_batch_groups": {
            "target_table_id": "VARCHAR(32) NULL",
            "target_table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
            "table_intent": f"{json_type} NULL",
        },
        "agent_batch_items": {
            "bulk_item_id": "VARCHAR(32) NULL",
            "target_table_id": "VARCHAR(32) NULL",
            "target_table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
            "table_intent": f"{json_type} NULL",
        },
        "agent_batch_runs": {
            "table_id": "VARCHAR(32) NULL",
            "table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
        },
        "agent_batch_plans": {
            "bulk_batch_id": "VARCHAR(32) NULL",
        },
        "report_graph_extraction_run": {
            "bulk_batch_id": "VARCHAR(32) NULL",
            "bulk_item_id": "VARCHAR(32) NULL",
        },
        "dataset_export_tasks": {
            "profile": "VARCHAR(32) NOT NULL DEFAULT 'legacy'",
            "business_field_count": "INTEGER NOT NULL DEFAULT 0",
            "includes_metadata": "BOOLEAN NOT NULL DEFAULT TRUE",
            "provenance_fields": f"{json_type} NULL",
            "exported_files": f"{json_type} NULL",
        },
        "data_assets": {
            "thumbnail_path": "TEXT NULL",
            "preview_path": "TEXT NULL",
            "asset_metadata": f"{json_type} NULL",
        },
        "stage_runs": {
            "changed_count": "INTEGER NOT NULL DEFAULT 0",
            "warning_count": "INTEGER NOT NULL DEFAULT 0",
            "rejected_count": "INTEGER NOT NULL DEFAULT 0",
            "rule_version": "VARCHAR(64) NOT NULL DEFAULT ''",
            "error_message": "TEXT NULL",
        },
    }
    with target_engine.begin() as connection:
        for table_name, columns in additions.items():
            if table_name not in tables:
                continue
            existing = {column["name"] for column in inspector.get_columns(table_name)}
            for column, definition in columns.items():
                if column not in existing:
                    connection.execute(
                        text(
                            f"ALTER TABLE {table_name} ADD COLUMN {column} {definition}"
                        )
                    )
        if "ingestion_runs" in tables:
            connection.execute(
                text(
                    "UPDATE ingestion_runs SET dedupe_fingerprint = fingerprint "
                    "WHERE dedupe_fingerprint IS NULL OR dedupe_fingerprint = ''"
                )
            )
            index_names = {
                item["name"]
                for item in inspect(target_engine).get_indexes("ingestion_runs")
            }
            if "ix_ingestion_runs_dedupe_fingerprint" not in index_names:
                connection.execute(
                    text(
                        "CREATE INDEX ix_ingestion_runs_dedupe_fingerprint "
                        "ON ingestion_runs (dedupe_fingerprint)"
                    )
                )
            if "ix_ingestion_runs_dataset_version" not in index_names:
                connection.execute(
                    text(
                        "CREATE INDEX ix_ingestion_runs_dataset_version "
                        "ON ingestion_runs (dataset_id, version_number)"
                    )
                )
            if "ix_ingestion_runs_resource_member" not in index_names:
                connection.execute(
                    text(
                        "CREATE INDEX ix_ingestion_runs_resource_member "
                        "ON ingestion_runs (dataset_id, resource_key, member_key)"
                    )
                )
            if "ix_ingestion_runs_structured_profile_id" not in index_names:
                connection.execute(
                    text(
                        "CREATE INDEX ix_ingestion_runs_structured_profile_id "
                        "ON ingestion_runs (structured_profile_id)"
                    )
                )
        if "datasets" in tables:
            dataset_indexes = {
                item["name"] for item in inspect(target_engine).get_indexes("datasets")
            }
            if "ix_datasets_current_run_id" not in dataset_indexes:
                connection.execute(
                    text(
                        "CREATE INDEX ix_datasets_current_run_id "
                        "ON datasets (current_run_id)"
                    )
                )
        bulk_indexes = {
            "ingestion_runs": {
                "ix_ingestion_runs_bulk_batch_id": ["bulk_batch_id"],
                "ix_ingestion_runs_bulk_item_id": ["bulk_item_id"],
            },
            "agent_batch_plans": {
                "ix_agent_batch_plans_bulk_batch_id": ["bulk_batch_id"],
            },
            "agent_batch_items": {
                "ix_agent_batch_items_bulk_item_id": ["bulk_item_id"],
            },
            "report_graph_extraction_run": {
                "ix_report_graph_extraction_run_bulk_batch_id": [
                    "bulk_batch_id"
                ],
                "ix_report_graph_extraction_run_bulk_item_id": [
                    "bulk_item_id"
                ],
            },
        }
        connection_inspector = inspect(connection)
        for table_name, indexes in bulk_indexes.items():
            if not connection_inspector.has_table(table_name):
                continue
            existing_indexes = {
                item["name"]
                for item in connection_inspector.get_indexes(table_name)
            }
            for index_name, columns in indexes.items():
                if index_name in existing_indexes:
                    continue
                connection.execute(
                    text(
                        f"CREATE INDEX {index_name} "
                        f"ON {table_name} ({', '.join(columns)})"
                    )
                )


def _ensure_dataset_table_columns(target_engine: Engine) -> None:
    """Finish table-level schema compatibility for existing data spaces."""
    inspector = inspect(target_engine)
    if not inspector.has_table("datasets"):
        return
    dialect = target_engine.dialect.name
    json_empty = "'{}'" if dialect == "sqlite" else "'{}'"
    with target_engine.begin() as connection:
        if inspector.has_table("dataset_records"):
            columns = {
                item["name"]
                for item in inspector.get_columns("dataset_records")
            }
            if "raw_locator" in columns:
                connection.execute(
                    text(
                        "UPDATE dataset_records "
                        f"SET raw_locator = {json_empty} "
                        "WHERE raw_locator IS NULL"
                    )
                )
            if "is_deleted" in columns:
                connection.execute(
                    text(
                        "UPDATE dataset_records SET is_deleted = FALSE "
                        "WHERE is_deleted IS NULL"
                    )
                )
            if "updated_at" in columns and "created_at" in columns:
                connection.execute(
                    text(
                        "UPDATE dataset_records SET updated_at = created_at "
                        "WHERE updated_at IS NULL"
                    )
                )
    _ensure_dataset_record_table_unique(target_engine)

    # Add the indexes referenced by table-level lookups only when missing.
    index_specs = (
        ("ingestion_runs", "ix_ingestion_runs_table_id", ("table_id",)),
        ("ingestion_runs", "ix_ingestion_runs_batch_id", ("batch_id",)),
        (
            "ingestion_runs",
            "ix_ingestion_runs_table_version",
            ("table_id", "version_number"),
        ),
        (
            "dataset_records",
            "ix_dataset_records_table_id",
            ("table_id",),
        ),
        (
            "dataset_records",
            "ix_dataset_records_table_record_key",
            ("table_id", "record_key"),
        ),
        (
            "dataset_records",
            "ix_dataset_records_table_source",
            ("table_id", "source_id", "source_object"),
        ),
        (
            "data_quality_checks",
            "ix_data_quality_checks_table_id",
            ("table_id",),
        ),
        (
            "auto_scan_jobs",
            "ix_auto_scan_jobs_target_table_id",
            ("target_table_id",),
        ),
        (
            "data_source_routes",
            "ix_data_source_routes_target_table_id",
            ("target_table_id",),
        ),
        (
            "auto_scan_runs",
            "ix_auto_scan_runs_table_id",
            ("table_id",),
        ),
        (
            "auto_scan_events",
            "ix_auto_scan_events_table_id",
            ("table_id",),
        ),
        (
            "agent_batch_groups",
            "ix_agent_batch_groups_target_table_id",
            ("target_table_id",),
        ),
        (
            "agent_batch_items",
            "ix_agent_batch_items_target_table_id",
            ("target_table_id",),
        ),
        (
            "agent_batch_runs",
            "ix_agent_batch_runs_table_id",
            ("table_id",),
        ),
    )
    for table_name, index_name, columns in index_specs:
        if not inspector.has_table(table_name):
            continue
        existing_columns = {
            item["name"] for item in inspector.get_columns(table_name)
        }
        if not set(columns).issubset(existing_columns):
            continue
        existing_indexes = {
            item["name"]
            for item in inspect(target_engine).get_indexes(table_name)
        }
        if index_name in existing_indexes:
            continue
        rendered = ", ".join(columns)
        with target_engine.begin() as connection:
            connection.execute(
                text(
                    f"CREATE INDEX {index_name} "
                    f"ON {table_name} ({rendered})"
                )
            )


def _dataset_record_unique_columns(
    target_engine: Engine,
) -> list[tuple[str, tuple[str, ...]]]:
    inspector = inspect(target_engine)
    if not inspector.has_table("dataset_records"):
        return []
    definitions: list[tuple[str, tuple[str, ...]]] = []
    for item in inspector.get_unique_constraints("dataset_records"):
        columns = tuple(item.get("column_names") or ())
        if columns:
            definitions.append((str(item.get("name") or ""), columns))
    for item in inspector.get_indexes("dataset_records"):
        if not item.get("unique"):
            continue
        columns = tuple(item.get("column_names") or ())
        if columns:
            definitions.append((str(item.get("name") or ""), columns))
    return definitions


def _rebuild_dataset_records_for_unique_constraint(
    target_engine: Engine,
    legacy_table_name: str,
) -> None:
    """SQLite cannot drop an inline constraint; rebuild the table in place."""
    from sqlalchemy.schema import CreateIndex, CreateTable

    from .models import DatasetRecord

    raw_connection = target_engine.raw_connection()
    cursor = raw_connection.cursor()
    temp_table = "dataset_records__legacy_unique"
    try:
        cursor.execute("PRAGMA foreign_keys = OFF")
        cursor.execute(
            f"ALTER TABLE {legacy_table_name} RENAME TO {temp_table}"
        )
        ddl = str(
            CreateTable(DatasetRecord.__table__).compile(
                dialect=target_engine.dialect
            )
        )
        cursor.execute(ddl)
        cursor.execute(f"PRAGMA table_info({temp_table})")
        old_columns = {row[1] for row in cursor.fetchall()}
        cursor.execute(f"PRAGMA table_info({legacy_table_name})")
        target_columns = [row[1] for row in cursor.fetchall()]
        select_expressions = []
        for name in target_columns:
            if name in old_columns:
                select_expressions.append(f'"{name}"')
            elif name == "table_id":
                select_expressions.append("NULL")
            elif name == "raw_locator":
                select_expressions.append("'{}'")
            elif name == "is_deleted":
                select_expressions.append("0")
            elif name == "updated_at" and "created_at" in old_columns:
                select_expressions.append('"created_at"')
        if select_expressions and len(select_expressions) == len(target_columns):
            column_sql = ", ".join(f'"{name}"' for name in target_columns)
            cursor.execute(
                f"INSERT INTO {legacy_table_name} ({column_sql}) "
                f"SELECT {', '.join(select_expressions)} FROM {temp_table}"
            )
        cursor.execute(f"DROP TABLE {temp_table}")
        for index in DatasetRecord.__table__.indexes:
            index_sql = str(
                CreateIndex(index).compile(dialect=target_engine.dialect)
            )
            cursor.execute(index_sql)
        raw_connection.commit()
    except Exception:
        raw_connection.rollback()
        raise
    finally:
        try:
            cursor.execute("PRAGMA foreign_keys = ON")
        except Exception:
            pass
        cursor.close()
        raw_connection.close()


def _ensure_dataset_record_table_unique(target_engine: Engine) -> None:
    if not inspect(target_engine).has_table("dataset_records"):
        return
    target_columns = ("dataset_id", "table_id", "fingerprint")
    definitions = _dataset_record_unique_columns(target_engine)
    if any(columns == target_columns for _, columns in definitions):
        # Remove any legacy two-column constraint that could still block the
        # same fingerprint in two different tables of one logical dataset.
        legacy = [
            name
            for name, columns in definitions
            if columns == ("dataset_id", "fingerprint") and name
        ]
        if not legacy:
            return
    else:
        legacy = [
            name
            for name, columns in definitions
            if columns == ("dataset_id", "fingerprint") and name
        ]

    dialect = target_engine.dialect.name
    if dialect == "sqlite" and legacy:
        _rebuild_dataset_records_for_unique_constraint(
            target_engine,
            "dataset_records",
        )
        return
    with target_engine.begin() as connection:
        for name in legacy:
            if dialect in {"mysql", "mariadb"}:
                connection.execute(
                    text(f"ALTER TABLE dataset_records DROP INDEX `{name}`")
                )
            elif dialect == "postgresql":
                connection.execute(
                    text(
                        f'ALTER TABLE dataset_records DROP CONSTRAINT "{name}"'
                    )
                )
        if not any(
            columns == target_columns
            for _, columns in _dataset_record_unique_columns(target_engine)
        ):
            connection.execute(
                text(
                    "CREATE UNIQUE INDEX uq_dataset_record_table_fingerprint "
                    "ON dataset_records (dataset_id, table_id, fingerprint)"
                )
            )


def _ensure_instance_mount_columns(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "instance_mounts" not in inspector.get_table_names():
        return
    mount_columns = {
        "content_fingerprint": "VARCHAR(96) NOT NULL DEFAULT ''",
        "target_scope": "VARCHAR(24) NOT NULL DEFAULT 'instance'",
        "media_instance_id": "VARCHAR(96) NOT NULL DEFAULT ''",
        "media_object_type_id": "VARCHAR(64) NOT NULL DEFAULT ''",
        "media_relation_type_id": "VARCHAR(64) NOT NULL DEFAULT ''",
        "media_sync_status": "VARCHAR(24) NOT NULL DEFAULT 'not_applicable'",
        "media_sync_error": "TEXT NULL",
        "media_synced_at": "DATETIME NULL",
        "table_id": "VARCHAR(32) NOT NULL DEFAULT ''",
        "table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
    }
    with target_engine.begin() as connection:
        existing = {
            column["name"] for column in inspector.get_columns("instance_mounts")
        }
        for column, definition in mount_columns.items():
            if column not in existing:
                connection.execute(
                    text(
                        f"ALTER TABLE instance_mounts ADD COLUMN {column} {definition}"
                    )
                )
        if inspector.has_table("instance_mount_sources"):
            source_existing = {
                column["name"]
                for column in inspector.get_columns("instance_mount_sources")
            }
            for column, definition in {
                "table_id": "VARCHAR(32) NOT NULL DEFAULT ''",
                "table_name": "VARCHAR(160) NOT NULL DEFAULT ''",
            }.items():
                if column not in source_existing:
                    connection.execute(
                        text(
                            "ALTER TABLE instance_mount_sources "
                            f"ADD COLUMN {column} {definition}"
                        )
                    )
        connection.execute(
            text(
                "UPDATE instance_mounts SET media_sync_error = '' "
                "WHERE media_sync_error IS NULL"
            )
        )
    for table_name, index_name in (
        ("instance_mounts", "ix_instance_mounts_table_id"),
        ("instance_mount_sources", "ix_instance_mount_sources_table_id"),
    ):
        if not inspector.has_table(table_name):
            continue
        indexes = {
            item["name"] for item in inspect(target_engine).get_indexes(table_name)
        }
        if index_name in indexes:
            continue
        with target_engine.begin() as connection:
            connection.execute(
                text(
                    f"CREATE INDEX {index_name} ON {table_name} (table_id)"
                )
            )


def _ensure_instance_mount_content_target_unique(target_engine: Engine) -> None:
    inspector = inspect(target_engine)
    if "instance_mounts" not in inspector.get_table_names():
        return
    target_columns = (
        "content_fingerprint",
        "target_kn_id",
        "target_object_type_id",
        "target_instance_uk",
    )
    unique_definitions = [
        *inspector.get_unique_constraints("instance_mounts"),
        *[
            index
            for index in inspector.get_indexes("instance_mounts")
            if index.get("unique")
        ],
    ]
    if any(
        tuple(definition.get("column_names") or ()) == target_columns
        for definition in unique_definitions
    ):
        return
    with target_engine.begin() as connection:
        legacy_mounts = connection.execute(
            text(
                "SELECT id, source_space_id, stable_record_id, "
                "content_fingerprint FROM instance_mounts"
            )
        ).mappings()
        for mount in legacy_mounts:
            if mount["content_fingerprint"]:
                continue
            fingerprint = (
                "legacy:"
                + sha256(
                    (f"{mount['source_space_id']}:{mount['stable_record_id']}").encode(
                        "utf-8"
                    )
                ).hexdigest()
            )
            connection.execute(
                text(
                    "UPDATE instance_mounts SET content_fingerprint = :fingerprint "
                    "WHERE id = :mount_id"
                ),
                {"fingerprint": fingerprint, "mount_id": mount["id"]},
            )
        mount_rows = connection.execute(
            text("SELECT * FROM instance_mounts")
        ).mappings()
        for mount in mount_rows:
            existing_source = connection.execute(
                text(
                    "SELECT 1 FROM instance_mount_sources "
                    "WHERE mount_id = :mount_id LIMIT 1"
                ),
                {"mount_id": mount["id"]},
            ).first()
            if existing_source is not None:
                continue
            source_id = sha256(
                f"legacy-source:{mount['id']}".encode("utf-8")
            ).hexdigest()[:32]
            connection.execute(
                text(
                    "INSERT INTO instance_mount_sources ("
                    "id, mount_id, source_space_id, source_space_name, "
                    "dataset_id, dataset_name, record_id, stable_record_id, "
                    "content_fingerprint, run_id, source_kind, source_title, source_object, "
                    "asset_path, media_type, file_size, content_preview, "
                    "source_locator, status, created_at, last_seen_at"
                    ") VALUES ("
                    ":id, :mount_id, :source_space_id, :source_space_name, "
                    ":dataset_id, :dataset_name, :record_id, :stable_record_id, "
                    ":content_fingerprint, :run_id, :source_kind, :source_title, :source_object, "
                    ":asset_path, :media_type, :file_size, :content_preview, "
                    ":source_locator, :status, :created_at, :last_seen_at"
                    ")"
                ),
                {
                    "id": source_id,
                    "mount_id": mount["id"],
                    "source_space_id": mount["source_space_id"],
                    "source_space_name": mount["source_space_name"],
                    "dataset_id": mount["dataset_id"],
                    "dataset_name": mount["dataset_name"],
                    "record_id": mount["record_id"],
                    "stable_record_id": mount["stable_record_id"],
                    "content_fingerprint": mount["content_fingerprint"],
                    "run_id": mount["run_id"],
                    "source_kind": mount["source_kind"],
                    "source_title": mount["source_title"],
                    "source_object": mount["source_object"],
                    "asset_path": mount["asset_path"],
                    "media_type": mount["media_type"],
                    "file_size": mount["file_size"],
                    "content_preview": mount["content_preview"],
                    "source_locator": "{}",
                    "status": mount["status"],
                    "created_at": mount["created_at"],
                    "last_seen_at": mount["updated_at"],
                },
            )
        duplicate = connection.execute(
            text(
                "SELECT 1 FROM instance_mounts "
                "GROUP BY content_fingerprint, target_kn_id, "
                "target_object_type_id, target_instance_uk "
                "HAVING COUNT(*) > 1 LIMIT 1"
            )
        ).first()
        if duplicate is None:
            connection.execute(
                text(
                    "CREATE UNIQUE INDEX uq_instance_mount_content_target "
                    "ON instance_mounts ("
                    "content_fingerprint, target_kn_id, "
                    "target_object_type_id, target_instance_uk)"
                )
            )


def _backfill_instance_mount_content_fingerprints() -> None:
    from .instance_mount_validation import load_source_record_snapshot
    from .models import Dataset, InstanceMount

    db = SessionLocal()
    try:
        mounts = list(
            db.query(InstanceMount)
            .filter(
                (InstanceMount.content_fingerprint.like("legacy:%"))
                | (InstanceMount.content_fingerprint.like("fallback:%"))
            )
            .all()
        )
        for mount in mounts:
            source_link = next(
                (source for source in mount.sources if source.status == "active"),
                None,
            )
            if source_link is None:
                continue
            source_db = None
            try:
                source_db = session_for_space(source_link.source_space_id)
                dataset = source_db.get(Dataset, source_link.dataset_id)
                if dataset is None:
                    continue
                snapshot = load_source_record_snapshot(
                    source_db,
                    dataset,
                    record_id=source_link.record_id,
                    stable_record_id_value=source_link.stable_record_id,
                )
                if snapshot is None:
                    continue
                mount.content_fingerprint = snapshot.content_fingerprint
                source_link.content_fingerprint = snapshot.content_fingerprint
                db.commit()
            except Exception:
                db.rollback()
            finally:
                if source_db is not None:
                    source_db.close()
    finally:
        db.close()


def _backfill_instance_mount_table_ids() -> None:
    """Attach table context to legacy mounts without changing stable IDs."""
    from .models import (
        DatasetTable,
        InstanceMount,
        InstanceMountSource,
    )

    control_db = SessionLocal()
    space_databases: dict[str, Session] = {}
    try:
        sources = list(
            control_db.scalars(
                select(InstanceMountSource).where(
                    (InstanceMountSource.table_id == "")
                    | (InstanceMountSource.table_id.is_(None))
                )
            )
        )
        for source in sources:
            space_db = space_databases.get(source.source_space_id)
            if space_db is None:
                try:
                    space_db = session_for_space(source.source_space_id)
                except Exception:
                    continue
                space_databases[source.source_space_id] = space_db
            table = space_db.scalar(
                select(DatasetTable).where(
                    DatasetTable.legacy_dataset_id == source.dataset_id
                )
            )
            if table is None:
                table = space_db.scalar(
                    select(DatasetTable)
                    .where(
                        DatasetTable.dataset_id == source.dataset_id,
                        DatasetTable.is_default.is_(True),
                    )
                    .limit(1)
                )
            if table is None:
                continue
            source.table_id = table.id
            source.table_name = table.display_name

        mounts = list(
            control_db.scalars(
                select(InstanceMount).where(
                    (InstanceMount.table_id == "")
                    | (InstanceMount.table_id.is_(None))
                )
            )
        )
        for mount in mounts:
            linked = next(
                (item for item in mount.sources if item.table_id),
                None,
            )
            if linked is not None:
                mount.table_id = linked.table_id
                mount.table_name = linked.table_name
        control_db.commit()
    except Exception:
        control_db.rollback()
        raise
    finally:
        for space_db in space_databases.values():
            space_db.close()
        control_db.close()


def get_db(request: Request) -> Generator[Session, None, None]:
    require_initialized_control_database()
    request.state.data_graph_id = (
        request.headers.get("x-data-ingestion-graph")
        or request.query_params.get("graph_id")
        or "default"
    ).strip() or "default"
    space_reference = (
        request.headers.get("x-data-ingestion-space")
        or request.query_params.get("space_id")
        or ""
    )
    if not space_reference.strip():
        raise HTTPException(status_code=400, detail="请选择数据空间")
    space: DataSpace | None = None
    try:
        space = resolve_data_space(space_reference)
        request.state.data_space_id = space.id
        request.state.data_space_slug = space.slug
        remember_publication_context_from_request(request, space.id)
        factory = session_factory_for_space(space.id)
    except LookupError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except Exception as error:
        if space is not None:
            _set_space_status(space.id, "error", _safe_error(error))
        raise HTTPException(
            status_code=503,
            detail="数据空间数据库不可用",
        ) from error
    db = factory()
    try:
        yield db
    finally:
        db.close()


def get_control_db() -> Generator[Session, None, None]:
    require_initialized_control_database()
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


_configure_control_database_from_environment()
