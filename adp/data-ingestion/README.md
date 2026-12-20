# Data Ingestion

[中文](README.zh.md) | English

Data Ingestion is an optional Foundry service that provides multi-source file import, staged
cleaning, idempotent persistence, scheduled discovery, a built-in Agent, and an MCP surface for
OpenBKN Studio.

## Supported inputs

- CSV and XLSX/XLSM
- PDF (text-layer first, with automatic simplified Chinese, traditional Chinese, and English
  OCR for scanned pages) and DOCX
- Images and video assets
- Local directory, FTP/SFTP, MySQL/PostgreSQL, and HTTP API source configuration

## Architecture

- Public API: `/api` on port `8000` behind the OpenBKN gateway prefix `/api/data-ingestion`
- Database: an external MySQL/MariaDB/PostgreSQL control database plus
  user-selected external databases for each data space; it never writes Vega or
  BKN tables
- Objects: existing OpenBKN MinIO/S3
- Scheduled scans: one replica because the first release uses an in-process scheduler
- Built-in Agent: the platform default large model from OpenBKN Model Management
- MCP: stdio for the built-in Agent and optional streamable HTTP for external clients
- Scanned-PDF OCR is configurable through `MAX_DOCUMENT_OCR_PAGES`, `PDF_OCR_DPI`, and
  `PDF_OCR_LANGUAGE`; defaults are 300 DPI, 50 OCR pages, and `chi_sim+chi_tra+eng`.

Downstream ontology extraction and other consumers should use the
[downstream integration contract](docs/downstream-integration.md). They must not read the
`data_ingestion` database directly.

Independent MySQL/MariaDB data-space routing is documented in
[data spaces](docs/data-spaces.md).

## Catalog baseline and controlled cleanup

Use `scripts/catalog_reliability_audit.py` before changing catalog resources:

```bash
python scripts/catalog_reliability_audit.py snapshot \
  --database-url "$DATA_SPACE_DATABASE_URL" \
  --database-name bkn \
  --output artifacts/catalog-snapshot.json

python scripts/catalog_reliability_audit.py dry-run \
  --snapshot artifacts/catalog-snapshot.json \
  --resources artifacts/vega-resources.json \
  --output artifacts/catalog-dry-run.json
```

The dry-run report separates internal tables, stale resources, active user
resources, and unknown resources. Cleanup only disables the explicit resource
IDs in the report:

```bash
python scripts/catalog_reliability_audit.py cleanup \
  --report artifacts/catalog-dry-run.json \
  --gateway-url "$BKN_GATEWAY_URL" \
  --access-token "$ACCESS_TOKEN" \
  --apply \
  --output artifacts/catalog-cleanup.json
```

Omit `--apply` to inspect the exact resource IDs first. The script never deletes
MySQL user tables and refuses to mark resources stale when discovery was
incomplete.

## Internal cleanup after instance deletion

For deletions on the knowledge network's `main` branch, the BKN worker calls
`POST /api/instance-mounts/instances/cleanup` directly on the service. Configure
the same `DATA_INGESTION_INTERNAL_TOKEN` on both services, `DATA_INGESTION_INTERNAL_URL`
on BKN and `VEGA_INTERNAL_URL` on Data Ingestion.

Send `X-Data-Ingestion-Internal-Token`, `X-Data-Ingestion-Actor-Subject` and
`X-Data-Ingestion-Actor-Type` headers. The JSON body contains `target_kn_id`,
`target_object_type_id`, the complete `target_instance_key` object and the start
of the deletion in Unix milliseconds as `deleted_at_ms`. The service cleans up
matching mounts last updated at or before that time and their derived media.
It returns the `mounts_removed` count. Retry the same cleanup request on failure
without repeating the business deletion.

## Local development

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
DATA_INGESTION_AUTH_ENABLED=false uvicorn app.main:app --reload --port 8000
make test
```

See [`README.zh.md`](README.zh.md) for the Chinese guide.
