# 结构化数据入库

`structured_standard` 统一处理 XML、JSON、JSONL/NDJSON、YAML 和 TSV。CSV 与 Excel
继续使用 `tabular_standard`。

## 处理流程

1. 按 Profile 识别格式、编码、记录路径和公共上下文字段。
2. JSON、JSONL、XML、TSV 在后台流式解析；YAML 安全加载并限制文件大小、深度、
   标签和锚点别名。
3. 规范化容器、空值、集合与展开路径，同时累计完整文件 Schema。页面预览最多展示
   20 条记录，但正式建表使用全量 Schema。
4. 解析结果写入有界规范化分段。清洗按分段执行，持久化按
   `structured_committed_segments` 保存检查点。
5. 兼容 Schema 通过逻辑 `field_schema`、版本和签名演进；业务数据仍保存于 JSON
   `payload`，不会为每个标签执行物理加列。

## Profile 接口

- `GET /api/structured-parse-profiles`
- `POST /api/structured-parse-profiles`
- `POST /api/structured-parse-profiles/validate`
- `GET /api/structured-parse-profiles/{profile_id}?version=N`
- `PUT /api/structured-parse-profiles/{profile_id}`：配置变化时创建新版本
- `POST /api/structured-parse-profiles/{profile_id}/copy`

Profile 版本不可变。`IngestionRun`、`BulkBatchItem`、自动扫描和源路由保存 Profile
版本及 Schema 快照，重试不会读取新的 Profile 版本。

常用配置：

- `record_path`
- `context_fields`
- `object_paths`、`collection_paths`、`expand_paths`
- `missing_collection_strategy`
- `namespace_strategy`
- `identifier_fields`、`type_rules`
- `field_mappings`、`primary_key`
- `schema_evolution_strategy`
- `table_match_strategy`、`target_table_id`
- `encoding`、`timezone`
- `cleaning_rules`
- `fixed_schema`

## 运行时配置

配置位于 `docker/compose.yml` 的 `data-ingestion` 服务：

- `STRUCTURED_MAX_RECORDS`
- `STRUCTURED_MAX_FIELDS`
- `STRUCTURED_MAX_DEPTH`
- `STRUCTURED_MAX_LINE_CHARS`
- `STRUCTURED_MAX_STAGED_BYTES`
- `STRUCTURED_SEGMENT_ROWS`
- `STRUCTURED_SEGMENT_BYTES`

规范化分段保存在数据卷的 `structured-work` 目录。成功和取消任务会立即清理；
失败任务保留分段供重试复用；超过 `BULK_BATCH_STAGING_RETENTION_HOURS` 的遗留目录
由后台清理。

## 兼容说明

- 现有单文件 `/api/runs` 和 HTTP 任务响应保持兼容。
- JSON 对象未配置 `record_path` 时作为一条记录；嵌套数组默认保持 JSON，不拆行。
- JSONL 坏行、TSV 错列/坏引号、XML/JSON 尾部坏记录会进入拒绝结果，不阻断此前合法
  记录。
- Schema 新字段追加为可空逻辑字段；删除字段、缩窄类型或同名类型冲突不会被静默合并。

