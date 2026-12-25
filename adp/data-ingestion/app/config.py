from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import quote

from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parents[1]
PROJECT_DIR = BASE_DIR
load_dotenv(PROJECT_DIR / ".env")

DATA_DIR = Path(os.getenv("DATA_DIR", str(PROJECT_DIR / "data"))).resolve()
STORAGE_DIR = Path(os.getenv("STORAGE_DIR", str(DATA_DIR / "storage"))).resolve()
STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local").strip().lower()
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "").strip()
S3_BUCKET = os.getenv("S3_BUCKET", "ingestion-data")
S3_PREFIX = os.getenv("S3_PREFIX", "").strip().strip("/")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "").strip()
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "").strip()
S3_REGION = os.getenv("S3_REGION", "us-east-1").strip()
S3_FORCE_PATH_STYLE = os.getenv("S3_FORCE_PATH_STYLE", "true").lower() in {
    "1",
    "true",
    "yes",
}
APP_ENV = os.getenv("APP_ENV", "development").strip().lower()
EXPLICIT_DATABASE_URL = (
    os.getenv("DATA_INGESTION_DATABASE_URL", "").strip()
    or os.getenv(
        "DATABASE_URL",
        "",
    ).strip()
)


def internal_control_database_url() -> str:
    enabled = os.getenv(
        "DATA_INGESTION_INTERNAL_CONTROL_DATABASE",
        "false",
    ).strip().lower() in {"1", "true", "yes"}
    password = os.getenv("MARIADB_PASSWORD", "").strip()
    if not enabled or not password:
        return ""
    host = os.getenv("MARIADB_HOST", "mariadb").strip() or "mariadb"
    port = os.getenv("MARIADB_PORT", "3306").strip() or "3306"
    user = os.getenv("MARIADB_USER", "jiuge-bkn").strip() or "jiuge-bkn"
    database = os.getenv("DATA_INGESTION_CONTROL_DATABASE_NAME", "adp").strip() or "adp"
    return (
        f"mysql+pymysql://{quote(user, safe='')}:{quote(password, safe='')}"
        f"@{host}:{port}/{database}?charset=utf8mb4"
    )


INTERNAL_CONTROL_DATABASE_URL = internal_control_database_url()
ENV_DATABASE_URL = INTERNAL_CONTROL_DATABASE_URL or EXPLICIT_DATABASE_URL
DATABASE_URL = ENV_DATABASE_URL
ALLOW_SQLITE_DATABASE = os.getenv(
    "ALLOW_SQLITE_DATABASE",
    "false",
).strip().lower() in {
    "1",
    "true",
    "yes",
}
CONTROL_DATABASE_CONFIG_PATH = Path(
    os.getenv(
        "CONTROL_DATABASE_CONFIG_PATH",
        str(DATA_DIR / "control-database.json"),
    )
).expanduser()
CONTROL_DATABASE_BOOTSTRAP_ENABLED = os.getenv(
    "CONTROL_DATABASE_BOOTSTRAP_ENABLED",
    "true",
).strip().lower() in {
    "1",
    "true",
    "yes",
}

if APP_ENV == "production" and (
    ENV_DATABASE_URL.startswith("sqlite") or ALLOW_SQLITE_DATABASE
):
    raise RuntimeError(
        "生产环境不允许使用 SQLite。请配置 MySQL/MariaDB/PostgreSQL 控制库，"
        "或启用前端控制库初始化。"
    )

DATA_DIR.mkdir(parents=True, exist_ok=True)
STORAGE_DIR.mkdir(parents=True, exist_ok=True)

APP_NAME = os.getenv("APP_NAME", "九格多源数据入库系统")
MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", str(512 * 1024 * 1024)))
MAX_DOCUMENT_TEXT_CHARS = int(os.getenv("MAX_DOCUMENT_TEXT_CHARS", "1000000"))
TEXT_PREVIEW_MAX_CHARS = max(
    200,
    int(os.getenv("TEXT_PREVIEW_MAX_CHARS", "1500")),
)
DOCUMENT_CHUNK_MAX_CHARS = max(
    500,
    int(os.getenv("DOCUMENT_CHUNK_MAX_CHARS", "4000")),
)
MAX_DOCUMENT_PAGES = int(os.getenv("MAX_DOCUMENT_PAGES", "500"))
MAX_DOCUMENT_OCR_PAGES = int(os.getenv("MAX_DOCUMENT_OCR_PAGES", "50"))
MAX_DOCUMENT_PROCESSING_SECONDS = float(
    os.getenv("MAX_DOCUMENT_PROCESSING_SECONDS", "300")
)
PDF_OCR_DPI = int(os.getenv("PDF_OCR_DPI", "300"))
PDF_OCR_LANGUAGE = os.getenv(
    "PDF_OCR_LANGUAGE",
    "chi_sim+chi_tra+eng",
).strip()
PDF_OCR_MIN_TEXT_CHARS = max(
    0,
    int(os.getenv("PDF_OCR_MIN_TEXT_CHARS", "40")),
)
RAPID_OCR_ENABLED = os.getenv("RAPID_OCR_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
}
RAPID_OCR_TEXT_SCORE = min(
    1.0,
    max(0.0, float(os.getenv("RAPID_OCR_TEXT_SCORE", "0.5"))),
)
RAPID_OCR_INTRA_OP_THREADS = max(
    1,
    int(os.getenv("RAPID_OCR_INTRA_OP_THREADS", "2")),
)
RAPID_OCR_INTER_OP_THREADS = max(
    1,
    int(os.getenv("RAPID_OCR_INTER_OP_THREADS", "1")),
)
RAPID_OCR_MAX_SIDE_LEN = max(
    640,
    int(os.getenv("RAPID_OCR_MAX_SIDE_LEN", "2000")),
)
RAPID_OCR_MAX_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("RAPID_OCR_MAX_CONCURRENCY", "2"))),
)
MAX_DOCUMENT_FAILED_PAGES = int(os.getenv("MAX_DOCUMENT_FAILED_PAGES", "20"))
MAX_TABULAR_ROWS = int(os.getenv("MAX_TABULAR_ROWS", "500000"))
STRUCTURED_MAX_RECORDS = int(
    os.getenv("STRUCTURED_MAX_RECORDS", str(MAX_TABULAR_ROWS))
)
STRUCTURED_MAX_FIELDS = int(os.getenv("STRUCTURED_MAX_FIELDS", "2000"))
STRUCTURED_MAX_DEPTH = int(os.getenv("STRUCTURED_MAX_DEPTH", "64"))
STRUCTURED_MAX_LINE_CHARS = int(
    os.getenv("STRUCTURED_MAX_LINE_CHARS", "1000000")
)
STRUCTURED_MAX_STAGED_BYTES = int(
    os.getenv("STRUCTURED_MAX_STAGED_BYTES", str(512 * 1024 * 1024))
)
STRUCTURED_SEGMENT_ROWS = int(
    os.getenv("STRUCTURED_SEGMENT_ROWS", "2000")
)
STRUCTURED_SEGMENT_BYTES = int(
    os.getenv("STRUCTURED_SEGMENT_BYTES", str(8 * 1024 * 1024))
)
INGESTION_INSERT_BATCH_SIZE = max(
    100,
    int(os.getenv("INGESTION_INSERT_BATCH_SIZE", "2000")),
)
MAX_MEDIA_PIXELS = int(os.getenv("MAX_MEDIA_PIXELS", "100000000"))
MEDIA_FFPROBE_TIMEOUT_SECONDS = int(os.getenv("MEDIA_FFPROBE_TIMEOUT_SECONDS", "20"))
DEDICATED_RECORD_THRESHOLD = int(os.getenv("DEDICATED_RECORD_THRESHOLD", "100000"))
TRUSTED_PROXY_HEADERS = os.getenv("TRUSTED_PROXY_HEADERS", "false").lower() in {
    "1",
    "true",
    "yes",
}
AUTH_ENABLED = os.getenv("DATA_INGESTION_AUTH_ENABLED", "true").lower() in {
    "1",
    "true",
    "yes",
}
HYDRA_ADMIN_URL = os.getenv(
    "HYDRA_ADMIN_URL",
    "http://bkn-safe-hydra-admin:4445",
).rstrip("/")
BKN_SAFE_URL = os.getenv("BKN_SAFE_URL", "http://bkn-safe:3000").rstrip("/")
VEGA_INTERNAL_URL = os.getenv(
    "VEGA_INTERNAL_URL", "http://vega-backend-svc:13014"
).rstrip("/")
BKN_GATEWAY_URL = os.getenv("BKN_GATEWAY_URL", "http://gateway").rstrip("/")
AUTHZ_RESOURCE_TYPE = os.getenv("DATA_INGESTION_AUTHZ_RESOURCE_TYPE", "data_ingestion")
AUTHZ_RESOURCE_ID = os.getenv("DATA_INGESTION_AUTHZ_RESOURCE_ID", "platform")
INTERNAL_SERVICE_TOKEN = os.getenv("DATA_INGESTION_INTERNAL_TOKEN", "").strip()
if APP_ENV == "production" and len(INTERNAL_SERVICE_TOKEN) < 24:
    raise RuntimeError(
        "生产环境必须设置至少 24 个字符的 DATA_INGESTION_INTERNAL_TOKEN。"
    )
CORS_ALLOW_ORIGINS = [
    item.strip()
    for item in os.getenv("CORS_ALLOW_ORIGINS", "").split(",")
    if item.strip()
]
MCP_API_URL = os.getenv("MCP_API_URL", "http://127.0.0.1:8000").rstrip("/")
MODEL_API_URL = os.getenv(
    "MODEL_API_URL",
    "http://mf-model-api:9898/api/mf-model-api/v1/chat/completions",
).rstrip("/")
MODEL_MANAGER_URL = os.getenv(
    "MODEL_MANAGER_URL",
    "http://mf-model-manager:9898",
).rstrip("/")
AGENT_MCP_URL = os.getenv(
    "AGENT_MCP_URL",
    "http://data-ingestion-mcp:8010/mcp",
).rstrip("/")
AGENT_SELF_API_URL = os.getenv(
    "AGENT_SELF_API_URL",
    "http://127.0.0.1:8000",
).rstrip("/")
DATA_SOURCE_SECRET_KEY = (
    os.getenv("DATA_SOURCE_SECRET_KEY", "").strip()
    or os.getenv("AGENT_SETTINGS_SECRET", "").strip()
    or "change-me-data-source-secret"
)
INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED = os.getenv(
    "INSTANCE_MOUNT_TARGET_VALIDATION_ENABLED",
    "true",
).lower() in {"1", "true", "yes"}
MEDIA_EVIDENCE_SYNC_ENABLED = os.getenv(
    "MEDIA_EVIDENCE_SYNC_ENABLED",
    "true",
).lower() in {"1", "true", "yes"}
if APP_ENV == "production" and DATA_SOURCE_SECRET_KEY == "change-me-data-source-secret":
    raise RuntimeError(
        "生产环境必须设置独立的 DATA_SOURCE_SECRET_KEY，不能使用默认值。"
    )
AGENT_MAX_TOOL_ROUNDS = int(os.getenv("AGENT_MAX_TOOL_ROUNDS", "20"))
AGENT_HISTORY_LIMIT = int(os.getenv("AGENT_HISTORY_LIMIT", "60"))
AGENT_MAX_OUTPUT_TOKENS = int(os.getenv("AGENT_MAX_OUTPUT_TOKENS", "65536"))
AGENT_MAX_OUTPUT_CONTINUATIONS = int(os.getenv("AGENT_MAX_OUTPUT_CONTINUATIONS", "1"))
AGENT_MAX_ATTACHMENTS = int(os.getenv("AGENT_MAX_ATTACHMENTS", "20"))
AGENT_MAX_ATTACHMENT_TOTAL_BYTES = int(
    os.getenv(
        "AGENT_MAX_ATTACHMENT_TOTAL_BYTES",
        str(1024 * 1024 * 1024),
    )
)
AGENT_BATCH_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("AGENT_BATCH_CONCURRENCY", "6"))),
)
INGESTION_UPLOAD_WORKERS = max(
    1,
    min(16, int(os.getenv("INGESTION_UPLOAD_WORKERS", "6"))),
)
INGESTION_PIPELINE_WORKERS = max(
    1,
    min(16, int(os.getenv("INGESTION_PIPELINE_WORKERS", "6"))),
)
INGESTION_TOTAL_CONCURRENCY = max(
    1,
    min(32, int(os.getenv("INGESTION_TOTAL_CONCURRENCY", "10"))),
)
DATABASE_SOURCE_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("DATABASE_SOURCE_CONCURRENCY", "3"))),
)
FILESYSTEM_SOURCE_CONCURRENCY = max(
    1,
    min(16, int(os.getenv("FILESYSTEM_SOURCE_CONCURRENCY", "6"))),
)
API_SOURCE_CONCURRENCY = max(
    1,
    min(16, int(os.getenv("API_SOURCE_CONCURRENCY", "4"))),
)
DATA_INGESTION_DB_POOL_SIZE = max(
    1,
    min(32, int(os.getenv("DATA_INGESTION_DB_POOL_SIZE", "8"))),
)
DATA_INGESTION_DB_MAX_OVERFLOW = max(
    0,
    min(32, int(os.getenv("DATA_INGESTION_DB_MAX_OVERFLOW", "8"))),
)
DATA_INGESTION_DB_TOTAL_CONNECTION_BUDGET = max(
    2,
    int(os.getenv("DATA_INGESTION_DB_TOTAL_CONNECTION_BUDGET", "64")),
)
DATA_INGESTION_DB_POOL_TIMEOUT_SECONDS = max(
    1,
    int(os.getenv("DATA_INGESTION_DB_POOL_TIMEOUT_SECONDS", "30")),
)
DATA_INGESTION_DB_POOL_RECYCLE_SECONDS = max(
    60,
    int(os.getenv("DATA_INGESTION_DB_POOL_RECYCLE_SECONDS", "1800")),
)
DATABASE_SOURCE_BATCH_SIZE = max(
    100,
    min(20000, int(os.getenv("DATABASE_SOURCE_BATCH_SIZE", "1000"))),
)
DATABASE_SOURCE_MAX_ROWS = max(
    1,
    int(os.getenv("DATABASE_SOURCE_MAX_ROWS", "500000")),
)
DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS = max(
    5,
    int(os.getenv("DATABASE_SOURCE_QUERY_TIMEOUT_SECONDS", "300")),
)
REPORT_EXTRACTION_TASK_WORKERS = max(
    1,
    min(16, int(os.getenv("REPORT_EXTRACTION_TASK_WORKERS", "6"))),
)
REPORT_GRAPH_PREPARE_CONCURRENCY = max(
    1,
    min(4, int(os.getenv("REPORT_GRAPH_PREPARE_CONCURRENCY", "2"))),
)
REPORT_GRAPH_EXTRACTION_WORKERS_TOTAL = max(
    1,
    min(32, int(os.getenv("REPORT_GRAPH_EXTRACTION_WORKERS_TOTAL", "8"))),
)
REPORT_IMAGE_PARSE_WORKERS = max(
    1,
    min(8, int(os.getenv("REPORT_IMAGE_PARSE_WORKERS", "3"))),
)
DB_WORK_CONCURRENCY = max(
    1,
    min(16, int(os.getenv("DB_WORK_CONCURRENCY", "8"))),
)
DB_WRITE_CONCURRENCY = max(
    1,
    min(16, int(os.getenv("DB_WRITE_CONCURRENCY", "4"))),
)
LLM_CALL_CONCURRENCY = max(
    1,
    min(32, int(os.getenv("LLM_CALL_CONCURRENCY", "7"))),
)
OCR_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("OCR_CONCURRENCY", "2"))),
)
REPORT_TASK_MAX_PENDING = max(
    1,
    min(5000, int(os.getenv("REPORT_TASK_MAX_PENDING", "200"))),
)
REPORT_TASK_MAX_PENDING_PER_GRAPH = max(
    1,
    min(500, int(os.getenv("REPORT_TASK_MAX_PENDING_PER_GRAPH", "50"))),
)
INGESTION_TASK_MAX_PENDING = max(
    1,
    min(5000, int(os.getenv("INGESTION_TASK_MAX_PENDING", "200"))),
)
INGESTION_TASK_MAX_PENDING_PER_DATASET = max(
    1,
    min(500, int(os.getenv("INGESTION_TASK_MAX_PENDING_PER_DATASET", "50"))),
)
BULK_BATCH_WORKERS = max(
    1,
    min(32, int(os.getenv("BULK_BATCH_WORKERS", "8"))),
)
BULK_BATCH_REQUEST_FILES = max(
    1,
    min(1000, int(os.getenv("BULK_BATCH_REQUEST_FILES", "20"))),
)
BULK_BATCH_MAX_RUNNING_GLOBAL = max(
    BULK_BATCH_WORKERS,
    min(64, int(os.getenv("BULK_BATCH_MAX_RUNNING_GLOBAL", str(BULK_BATCH_WORKERS)))),
)
BULK_BATCH_MAX_RUNNING_PER_SPACE = max(
    1,
    min(32, int(os.getenv("BULK_BATCH_MAX_RUNNING_PER_SPACE", "6"))),
)
BULK_BATCH_MAX_RUNNING_PER_BATCH = max(
    1,
    min(32, int(os.getenv("BULK_BATCH_MAX_RUNNING_PER_BATCH", "4"))),
)
BULK_BATCH_MAX_RUNNING_PER_DATASET = max(
    1,
    min(32, int(os.getenv("BULK_BATCH_MAX_RUNNING_PER_DATASET", "4"))),
)
BULK_BATCH_MAX_RUNNING_PER_SOURCE = max(
    1,
    min(32, int(os.getenv("BULK_BATCH_MAX_RUNNING_PER_SOURCE", "3"))),
)
BULK_BATCH_LEASE_SECONDS = max(
    10,
    min(3600, int(os.getenv("BULK_BATCH_LEASE_SECONDS", "180"))),
)
BULK_BATCH_HEARTBEAT_SECONDS = max(
    3,
    min(300, int(os.getenv("BULK_BATCH_HEARTBEAT_SECONDS", "30"))),
)
BULK_BATCH_POLL_SECONDS = max(
    0.25,
    min(30.0, float(os.getenv("BULK_BATCH_POLL_SECONDS", "1"))),
)
BULK_BATCH_RETRY_BASE_SECONDS = max(
    1,
    min(600, int(os.getenv("BULK_BATCH_RETRY_BASE_SECONDS", "5"))),
)
BULK_BATCH_RETRY_MAX_SECONDS = max(
    BULK_BATCH_RETRY_BASE_SECONDS,
    min(3600, int(os.getenv("BULK_BATCH_RETRY_MAX_SECONDS", "300"))),
)
BULK_BATCH_STAGING_GLOBAL_BYTES = max(
    64 * 1024 * 1024,
    int(os.getenv("BULK_BATCH_STAGING_GLOBAL_BYTES", str(20 * 1024 * 1024 * 1024))),
)
BULK_BATCH_STAGING_MAX_BYTES = max(
    64 * 1024 * 1024,
    int(os.getenv("BULK_BATCH_STAGING_MAX_BYTES", str(50 * 1024 * 1024 * 1024))),
)
BULK_BATCH_STAGING_RETENTION_HOURS = max(
    1,
    min(24 * 30, int(os.getenv("BULK_BATCH_STAGING_RETENTION_HOURS", "72"))),
)
BULK_LARGE_FILE_THRESHOLD_BYTES = max(
    1024 * 1024,
    int(os.getenv("BULK_LARGE_FILE_THRESHOLD_BYTES", str(64 * 1024 * 1024))),
)
BULK_LARGE_FILE_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("BULK_LARGE_FILE_CONCURRENCY", "2"))),
)
DB_PRESSURE_THREADS_RUNNING = max(
    1,
    int(os.getenv("DB_PRESSURE_THREADS_RUNNING", "35")),
)
DB_PRESSURE_CONNECTIONS = max(
    1,
    int(os.getenv("DB_PRESSURE_CONNECTIONS", "140")),
)
DB_PRESSURE_RESUME_THREADS_RUNNING = max(
    1,
    min(
        DB_PRESSURE_THREADS_RUNNING,
        int(
            os.getenv(
                "DB_PRESSURE_RESUME_THREADS_RUNNING",
                str(max(1, DB_PRESSURE_THREADS_RUNNING * 7 // 10)),
            )
        ),
    ),
)
DB_PRESSURE_RESUME_CONNECTIONS = max(
    1,
    min(
        DB_PRESSURE_CONNECTIONS,
        int(
            os.getenv(
                "DB_PRESSURE_RESUME_CONNECTIONS",
                str(max(1, DB_PRESSURE_CONNECTIONS * 7 // 10)),
            )
        ),
    ),
)
DB_PRESSURE_RECOVERY_COOLDOWN_SECONDS = max(
    1,
    min(600, int(os.getenv("DB_PRESSURE_RECOVERY_COOLDOWN_SECONDS", "30"))),
)
BACKPRESSURE_SECONDS = max(
    1,
    min(300, int(os.getenv("BACKPRESSURE_SECONDS", "15"))),
)
DB_PRESSURE_MONITOR_SECONDS = max(
    2.0,
    min(60.0, float(os.getenv("DB_PRESSURE_MONITOR_SECONDS", "5"))),
)
GRAPH_SYNC_DEBOUNCE_SECONDS = max(
    0.0,
    min(10.0, float(os.getenv("GRAPH_SYNC_DEBOUNCE_SECONDS", "0.75"))),
)
AUTO_SCAN_ENABLED = os.getenv("AUTO_SCAN_ENABLED", "true").lower() in {
    "1",
    "true",
    "yes",
}
AUTO_SCAN_TICK_SECONDS = int(os.getenv("AUTO_SCAN_TICK_SECONDS", "5"))
AUTO_SCAN_CONCURRENCY = max(
    1,
    min(8, int(os.getenv("AUTO_SCAN_CONCURRENCY", "6"))),
)
AUTO_SCAN_MAX_FILES_PER_RUN = int(
    os.getenv("AUTO_SCAN_MAX_FILES_PER_RUN", "20"),
)
AUTO_SCAN_FILE_STABILITY_SECONDS = float(
    os.getenv("AUTO_SCAN_FILE_STABILITY_SECONDS", "0.05")
)
AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS = int(
    os.getenv("AUTO_SCAN_FULL_HASH_INTERVAL_SECONDS", "86400")
)
AUTO_SCAN_DATABASE_FULL_SNAPSHOT_INTERVAL_SECONDS = int(
    os.getenv("AUTO_SCAN_DATABASE_FULL_SNAPSHOT_INTERVAL_SECONDS", "86400")
)
CATALOG_DISCOVERY_WAIT_SECONDS = float(
    os.getenv("CATALOG_DISCOVERY_WAIT_SECONDS", "60")
)
REPORT_GRAPH_OUTBOX_LEASE_SECONDS = int(
    os.getenv("REPORT_GRAPH_OUTBOX_LEASE_SECONDS", "300")
)
MCP_ALLOWED_ROOTS = os.getenv(
    "MCP_ALLOWED_ROOTS",
    str(PROJECT_DIR),
).split(os.pathsep)
MCP_AUTH_ENABLED = os.getenv("MCP_AUTH_ENABLED", "true").lower() in {
    "1",
    "true",
    "yes",
}
MCP_RESOURCE_URL = os.getenv(
    "MCP_RESOURCE_URL",
    "http://data-ingestion-mcp:8010",
).rstrip("/")
OAUTH_ISSUER_URL = os.getenv(
    "OAUTH_ISSUER_URL",
    "http://bkn-safe-hydra-public:4444",
).rstrip("/")
