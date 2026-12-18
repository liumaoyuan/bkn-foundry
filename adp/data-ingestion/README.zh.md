# 多源数据入库

[中文](README.zh.md) | [English](README.md)

多源数据入库是 Foundry 的可选服务，为 OpenBKN Studio 提供文件接入、分阶段清洗、幂等写入、
自动扫描、内置 Agent 和 MCP 工具。

## 支持范围

- CSV、XLSX/XLSM，Excel 全部工作表
- PDF（优先读取文本层，扫描页自动执行简繁中文和英文 OCR）、DOCX
- 图片与视频资产
- 本地上传/目录、FTP/SFTP、MySQL/PostgreSQL、HTTP API 数据源配置

## 集成约束

- OpenBKN 网关路径为 `/api/data-ingestion`，服务内部继续使用原项目的 `/api` 路径。
- 数据库使用独立的 `data_ingestion` schema，不写 Vega 或 BKN 表；控制库支持
  MySQL、MariaDB 和 PostgreSQL。
- 原始文件和中间产物进入现有 MinIO/S3。
- 自动扫描首版依赖进程内调度器，因此生产副本数固定为 1。
- 所有公开请求先经过 Hydra introspection，再通过 bkn-safe 校验
  `data_ingestion:op` 权限。
- 入库 Agent 直接复用 **模型管理** 的默认大模型，并沿用现有模型权限与配额。
- MCP 服务只供平台内部使用；stdio MCP 供内置 Agent 调用。
- 扫描 PDF 的 OCR 支持 `MAX_DOCUMENT_OCR_PAGES`、`PDF_OCR_DPI` 和
  `PDF_OCR_LANGUAGE` 配置；默认 300 DPI、最多 50 个扫描页，
  使用 `chi_sim+chi_tra+eng`。

下游本体抽取、实体识别和知识构建功能的接入方式见
[`docs/downstream-integration.md`](docs/downstream-integration.md)。

独立数据库数据空间的配置和路由方式见
[`docs/data-spaces.md`](docs/data-spaces.md)。

## 数据目录基线与受控清理

修改数据目录资源前，先使用 `scripts/catalog_reliability_audit.py` 生成快照与 dry-run：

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

报告会区分内部表、失效资源、正常用户资源和未确定资源。清理只禁用报告中明确列出的资源 ID；
不传 `--apply` 时只输出待处理资源，不执行修改。该脚本不会删除 MySQL 用户表，扫描不完整时也不会
判定资源失效。

## 对象实例删除后的内部清理

BKN 在知识网络的 `main` 分支删除实例后，由事件处理器调用
`POST /api/instance-mounts/instances/cleanup`。此接口仅供服务间调用，不经公开网关。
两端需配置相同的 `DATA_INGESTION_INTERNAL_TOKEN`。BKN 通过
`DATA_INGESTION_INTERNAL_URL` 访问本服务，本服务通过 `VEGA_INTERNAL_URL` 访问 Vega。

请求头包含 `X-Data-Ingestion-Internal-Token`、`X-Data-Ingestion-Actor-Subject`
和 `X-Data-Ingestion-Actor-Type`。请求体包含 `target_kn_id`、`target_object_type_id`、
完整主键对象 `target_instance_key` 和删除开始时间 `deleted_at_ms`（Unix 毫秒）。
仅处理该时间之前或同时更新的匹配挂载及其派生媒体。成功时返回 `mounts_removed` 数量。
失败时可重试同一请求，无需再次删除业务实例。

## 本地运行

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
DATABASE_URL=postgresql+psycopg://user:password@127.0.0.1:5432/data_ingestion \
DATA_INGESTION_AUTH_ENABLED=false uvicorn app.main:app --reload --port 8000
make test
```
