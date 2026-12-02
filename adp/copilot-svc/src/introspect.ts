/**
 * 直连数据库内省（P3）：只读连接主流与国产数据库，读取数据字典与少量样例数据，
 * 组装成与 DDL 解析同构的 Schema，复用后续「结构 → 本体」的分析链路。
 *
 * 支持范围：
 * - MySQL 协议族：MySQL / MariaDB / GBase 8a / OceanBase / TiDB
 * - PostgreSQL 协议族：PostgreSQL / KingbaseES / HighGo / GaussDB / UXDB / Vastbase
 * - 独立协议：SQL Server / Oracle / 达梦（DM）/ SAP HANA
 *
 * 安全约束：
 * - 只执行固定的元数据查询与 `LIMIT n` 抽样，不接受用户 SQL；
 * - 会话级只读（MySQL `SET SESSION TRANSACTION READ ONLY` / PG `default_transaction_read_only=on`）；
 * - 连接超时 8s、查询超时 15s、表数上限 200、抽样表数上限 30；
 * - 密码不落日志、不持久化。
 */
import { createConnection, type RowDataPacket } from "mysql2/promise";
import { Client } from "pg";

import type { Schema, SchemaColumn, SchemaDialect, SchemaForeignKey, SchemaTable } from "./schema.js";
import { openSshTunnel, type SshTunnelConfig } from "./ssh-tunnel.js";
import { introspectDameng, introspectHana, introspectOracle, introspectSqlServer } from "./introspect-adapters.js";

export type IntrospectDialect = "mysql" | "postgres" | "sqlserver" | "oracle" | "dameng" | "hana";

/** 同一协议下的具体产品，用于默认端口与界面展示。 */
export type IntrospectFlavor =
  | "mysql"
  | "mariadb"
  | "gbase"
  | "oceanbase"
  | "tidb"
  | "postgresql"
  | "kingbase"
  | "highgo"
  | "gaussdb"
  | "uxdb"
  | "vastbase"
  | "sqlserver"
  | "oracle"
  | "dameng"
  | "hana";

export type IntrospectSampling = "fast" | "standard" | "deep";

export type SslMode = "disable" | "prefer" | "require" | "verify-ca" | "verify-full";

export type IntrospectTarget = {
  dialect: IntrospectDialect;
  /** 可选：具体产品名，仅影响默认端口与展示，不影响驱动选择。 */
  flavor?: IntrospectFlavor;
  host: string;
  port: number;
  /** 数据库/服务名；达梦与 HANA 可留空（使用 schema 或登录用户默认空间）。 */
  database?: string;
  user: string;
  password: string;
  /** PostgreSQL/Oracle/达梦/HANA 的 schema；SQL Server 的 schema 默认 dbo。 */
  schema?: string;
  /** 读取多个 schema（MySQL 为多个 database）；为空时退回单个 schema/database。 */
  schemas?: string[];
  maxTables?: number;
  /** 只读取这些表（大小写不敏感）；留空表示按 maxTables 全量读取。 */
  tables?: string[];
  /** 只取结构、不抽样数据（用于先列出可选表的轻量读取）。 */
  skipSamples?: boolean;
  /** 取样深度：fast=30 表×5 行，standard=60 表×20 行，deep=150 表×50 行。 */
  sampling?: IntrospectSampling;
  /** SSL 模式；缺省 prefer（能加密就加密，不校验证书）。 */
  sslMode?: SslMode;
  /** 自签 CA 证书 PEM（可选）。 */
  sslCa?: string;
  /** 经跳板机（SSH 端口转发）连接时的参数。 */
  ssh?: SshTunnelConfig;
};

export type IntrospectResult = {
  schema: Schema;
  scannedTables: number;
  serverVersion: string;
  /** 本次取样统计，便于界面提示“读了多少表、抽了多少行”。 */
  sampling?: { mode: IntrospectSampling; tables: number; rows: number };
};

const MAX_TABLES = 200;
const SAMPLE_ROW_LIMITS: Record<IntrospectSampling, number> = { fast: 5, standard: 20, deep: 50 };
const SAMPLE_TABLE_LIMITS: Record<IntrospectSampling, number> = { fast: 30, standard: 60, deep: 150 };
const MAX_SAMPLED_ROWS = 2000;
const MAX_SAMPLE_COLUMNS = 16;
const SSL_MODES: SslMode[] = ["disable", "prefer", "require", "verify-ca", "verify-full"];
const CONNECT_TIMEOUT_MS = 8_000;
const QUERY_TIMEOUT_MS = 15_000;

const DIALECTS: IntrospectDialect[] = ["mysql", "postgres", "sqlserver", "oracle", "dameng", "hana"];

const DIALECT_LABELS: Record<IntrospectDialect, string> = {
  mysql: "MySQL",
  postgres: "PostgreSQL",
  sqlserver: "SQL Server",
  oracle: "Oracle",
  dameng: "达梦",
  hana: "SAP HANA",
};

const FLAVOR_DIALECT: Record<IntrospectFlavor, IntrospectDialect> = {
  mysql: "mysql",
  mariadb: "mysql",
  gbase: "mysql",
  oceanbase: "mysql",
  tidb: "mysql",
  postgresql: "postgres",
  kingbase: "postgres",
  highgo: "postgres",
  gaussdb: "postgres",
  uxdb: "postgres",
  vastbase: "postgres",
  sqlserver: "sqlserver",
  oracle: "oracle",
  dameng: "dameng",
  hana: "hana",
};

const DEFAULT_PORTS: Record<IntrospectFlavor, number> = {
  mysql: 3306,
  mariadb: 3306,
  gbase: 5258,
  oceanbase: 2881,
  tidb: 4000,
  postgresql: 5432,
  kingbase: 54321,
  highgo: 5866,
  gaussdb: 8000,
  uxdb: 5432,
  vastbase: 5432,
  sqlserver: 1433,
  oracle: 1521,
  dameng: 5236,
  hana: 30015,
};

const DIALECT_DEFAULT_PORT: Record<IntrospectDialect, number> = {
  mysql: 3306,
  postgres: 5432,
  sqlserver: 1433,
  oracle: 1521,
  dameng: 5236,
  hana: 30015,
};

/** 需要填写数据库/服务名的方言（达梦、HANA 可省略）。 */
const DATABASE_REQUIRED: Record<IntrospectDialect, boolean> = {
  mysql: true,
  postgres: true,
  sqlserver: true,
  oracle: true,
  dameng: false,
  hana: false,
};

function readText(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

/** 校验并补全连接参数；错误信息面向界面，不包含密码。 */
export function normalizeIntrospectTarget(
  raw: unknown,
): { ok: true; target: IntrospectTarget } | { ok: false; errors: string[] } {
  const body = (raw ?? {}) as Record<string, unknown>;
  const errors: string[] = [];
  const dialectInput = readText(body.dialect).toLowerCase();
  const dialect = DIALECTS.find((item) => item === dialectInput);
  const dialectLabel = dialect ? DIALECT_LABELS[dialect] : "";

  if (!dialect) {
    errors.push("请选择数据库类型");
  }

  const flavorInput = readText(body.flavor).toLowerCase();
  let flavor: IntrospectFlavor | undefined;
  if (flavorInput) {
    const matched = (Object.keys(FLAVOR_DIALECT) as IntrospectFlavor[]).find((item) => item === flavorInput);
    if (!matched) {
      errors.push(`未知的数据库产品：${flavorInput}`);
    } else if (dialect && FLAVOR_DIALECT[matched] !== dialect) {
      errors.push(`${matched} 不属于 ${dialectLabel} 协议，请检查数据库类型`);
    } else {
      flavor = matched;
    }
  }

  const host = readText(body.host);
  if (!host) {
    errors.push("请填写数据库地址");
  }

  const database = readText(body.database);
  if (!database && dialect && DATABASE_REQUIRED[dialect]) {
    errors.push(dialect === "oracle" ? "请填写 Oracle 服务名（SERVICE_NAME）" : "请填写数据库名");
  }

  const user = readText(body.user);
  if (!user) {
    errors.push("请填写数据库用户名");
  }

  const password = typeof body.password === "string" ? body.password : "";
  if (!password) {
    errors.push("请填写数据库密码");
  }

  const portInput = Number(body.port);
  const fallbackPort = flavor
    ? DEFAULT_PORTS[flavor]
    : dialect
      ? DIALECT_DEFAULT_PORT[dialect]
      : 3306;
  const port = Number.isFinite(portInput) && portInput > 0 && portInput < 65536 ? Math.trunc(portInput) : fallbackPort;

  const maxTablesInput = Number(body.maxTables);
  const maxTables =
    Number.isFinite(maxTablesInput) && maxTablesInput > 0
      ? Math.min(Math.trunc(maxTablesInput), MAX_TABLES)
      : MAX_TABLES;

  const sslInput = readText(body.sslMode).toLowerCase();
  const sslMode: SslMode = SSL_MODES.find((mode) => mode === sslInput) ?? "prefer";
  const sslCa = typeof body.sslCa === "string" && body.sslCa.trim().length > 0 ? body.sslCa.trim() : undefined;
  const ssh = readSshConfig(body.ssh);
  if (body.ssh && typeof body.ssh === "object" && !ssh) {
    errors.push("跳板机参数不完整：需要主机、用户名，以及密码或私钥");
  }

  if (errors.length > 0) {
    return { ok: false, errors };
  }

  const schema = readText(body.schema) || undefined;
  const schemas = readSchemaSelection(body.schemas);
  const tables = readTableSelection(body.tables);
  const samplingInput = readText(body.sampling).toLowerCase();
  const sampling: IntrospectSampling =
    samplingInput === "fast" || samplingInput === "deep" ? samplingInput : "standard";
  return {
    ok: true,
    target: {
      dialect: dialect as IntrospectDialect,
      flavor,
      host,
      port,
      database: database || undefined,
      user,
      password,
      schema,
      schemas,
      maxTables,
      tables,
      sampling,
      sslMode,
      sslCa,
      ssh,
    },
  };
}

/** 解析跳板机参数：host/user 必填，password 或 privateKey 至少一个。 */
function readSshConfig(input: unknown): SshTunnelConfig | undefined {
  const body = (input ?? {}) as Record<string, unknown>;
  const host = readText(body.host);
  const user = readText(body.user);
  if (!host || !user) {
    return undefined;
  }
  const portInput = Number(body.port);
  const port = Number.isFinite(portInput) && portInput > 0 && portInput < 65536 ? Math.trunc(portInput) : 22;
  const password = typeof body.password === "string" && body.password.length > 0 ? body.password : undefined;
  const privateKey = typeof body.privateKey === "string" && body.privateKey.trim().length > 0 ? body.privateKey : undefined;
  if (!password && !privateKey) {
    return undefined;
  }
  return { host, port, user, password, privateKey };
}

function mysqlSslOptions(target: IntrospectTarget): Record<string, unknown> | undefined {
  const mode = target.sslMode ?? "prefer";
  if (mode === "disable") {
    return undefined;
  }
  return { rejectUnauthorized: mode.startsWith("verify"), ca: target.sslCa };
}

function postgresSslOptions(target: IntrospectTarget): Record<string, unknown> | boolean | undefined {
  const mode = target.sslMode ?? "prefer";
  if (mode === "disable") {
    return undefined;
  }
  return { rejectUnauthorized: mode.startsWith("verify"), ca: target.sslCa };
}

/** 有 SSH 配置时先开本地转发端口，把连接改到本机，跑完关闭。 */
async function withEffectiveTarget<T>(
  target: IntrospectTarget,
  run: (effective: IntrospectTarget) => Promise<T>,
): Promise<T> {
  if (!target.ssh) {
    return run(target);
  }
  const tunnel = await openSshTunnel(target.ssh, { host: target.host, port: target.port });
  try {
    return await run({ ...target, host: tunnel.localHost, port: tunnel.localPort });
  } finally {
    await tunnel.close();
  }
}
/** 解析"只读取这些表"：去空白、去重（大小写不敏感）、最多 300 个。 */
function readTableSelection(input: unknown): string[] | undefined {
  if (!Array.isArray(input)) {
    return undefined;
  }
  const seen = new Set<string>();
  const result: string[] = [];
  for (const item of input) {
    const name = readText(item).trim();
    if (!name) {
      continue;
    }
    const key = name.toLowerCase();
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    result.push(name);
    if (result.length >= 300) {
      break;
    }
  }
  return result.length > 0 ? result : undefined;
}

/** 解析多 schema：数组或逗号分隔字符串；去空白、去重、最多 20 个。 */
function readSchemaSelection(input: unknown): string[] | undefined {
  const raw = Array.isArray(input)
    ? input
    : typeof input === "string"
      ? input.split(/[,，]/)
      : [];
  const seen = new Set<string>();
  const result: string[] = [];
  for (const item of raw) {
    const name = readText(item).trim();
    if (!name || seen.has(name)) {
      continue;
    }
    seen.add(name);
    result.push(name);
    if (result.length >= 20) {
      break;
    }
  }
  return result.length > 0 ? result : undefined;
}

type SampleColumn = { name: string; type: string; primaryKey?: boolean };

/** 采样只取“有信息量”的列：主键、键列、短文本、数值、时间；跳过 blob/json/longtext。 */
function pickSampleColumns(columns: SampleColumn[]): string[] {
  const picked: string[] = [];
  const add = (name: string) => {
    if (picked.length < MAX_SAMPLE_COLUMNS && !picked.includes(name)) {
      picked.push(name);
    }
  };
  const usable = columns.filter((column) => !/blob|clob|json|geometry|binary|longtext|mediumtext/i.test(column.type));
  for (const column of usable) {
    if (column.primaryKey) {
      add(column.name);
    }
  }
  for (const column of usable) {
    if (/(^|_)(id|code|no|sn|type|status|state)$/i.test(column.name)) {
      add(column.name);
    }
  }
  for (const column of usable) {
    if (/char|text|string/i.test(column.type)) {
      add(column.name);
    }
  }
  for (const column of usable) {
    if (/int|decimal|numeric|number|float|double/i.test(column.type)) {
      add(column.name);
    }
  }
  for (const column of usable) {
    if (/date|time/i.test(column.type)) {
      add(column.name);
    }
  }
  for (const column of usable) {
    add(column.name);
  }
  return picked;
}

/** 按方言给标识符加引号（采样 SQL 用）。 */
function quoteSampleIdentifier(raw: string, dialect: IntrospectDialect): string {
  if (dialect === "mysql") {
    return "`" + raw.split("`").join("``") + "`";
  }
  if (dialect === "sqlserver") {
    return "[" + raw.split("]").join("]]") + "]";
  }
  return '"' + raw.split('"').join('""') + '"';
}
/**
 * 按用户勾选的表名过滤元数据行（大小写不敏感）。未勾选时原样返回。
 * 只影响"读哪些表"，不改任何查询语句的结构，因此仍然只做只读元数据查询。
 */
export function selectTableNames<T>(rows: T[], nameOf: (row: T) => string, only?: string[]): T[] {
  if (!only || only.length === 0) {
    return rows;
  }
  const wanted = new Set(only.map((name) => name.trim().toLowerCase()).filter(Boolean));
  if (wanted.size === 0) {
    return rows;
  }
  return rows.filter((row) => wanted.has(nameOf(row).trim().toLowerCase()));
}

/** 把元数据行组装成 Schema（导出以便单测，不依赖真实数据库）。 */
export function buildSchemaFromMetadata(input: {
  dialect: SchemaDialect;
  tables: Array<{ name: string; comment?: string; samples?: string[][] }>;
  columns: Array<{
    table: string;
    name: string;
    type: string;
    comment?: string;
    nullable?: boolean;
    primaryKey?: boolean;
  }>;
  foreignKeys: Array<{ table: string; column: string; refTable: string; refColumn: string }>;
}): Schema {
  const byTable = new Map<string, SchemaTable>();
  for (const table of input.tables) {
    byTable.set(table.name, {
      name: table.name,
      comment: table.comment || undefined,
      columns: [],
      foreignKeys: [],
      samples: table.samples,
    });
  }

  for (const column of input.columns) {
    const table = byTable.get(column.table);
    if (!table) {
      continue;
    }
    const item: SchemaColumn = {
      name: column.name,
      type: column.type,
      comment: column.comment || undefined,
      nullable: column.nullable,
      primaryKey: column.primaryKey,
    };
    table.columns.push(item);
  }

  for (const fk of input.foreignKeys) {
    byTable.get(fk.table)?.foreignKeys.push({
      column: fk.column,
      refTable: fk.refTable,
      refColumn: fk.refColumn,
    });
  }

  const tables = Array.from(byTable.values()).filter((table) => table.columns.length > 0);
  const hasComments = tables.some(
    (table) => Boolean(table.comment) || table.columns.some((column) => Boolean(column.comment)),
  );

  return { dialect: input.dialect, tables, hasComments };
}

function toSamples(
  rows: Record<string, unknown>[],
  columns: string[],
): string[][] {
  return rows.map((row) =>
    columns.map((column) => {
      const value = row[column];
      if (value === null || value === undefined) {
        return "";
      }
      if (value instanceof Date) {
        return value.toISOString();
      }
      return String(value);
    }),
  );
}

async function introspectMySql(target: IntrospectTarget): Promise<IntrospectResult> {
  const connection = await createConnection({
    host: target.host,
    port: target.port,
    user: target.user,
    password: target.password,
    database: target.database,
    connectTimeout: CONNECT_TIMEOUT_MS,
    multipleStatements: false,
    charset: "utf8mb4",
    ssl: mysqlSslOptions(target),
  });

  try {
    // 只读会话：即使驱动意外拼错语句，也不会写入业务库。
    await connection.query("SET SESSION TRANSACTION READ ONLY").catch(() => undefined);
    await connection.query("SET SESSION MAX_EXECUTION_TIME = 15000").catch(() => undefined);

    const [versionRows] = await connection.query<RowDataPacket[]>("SELECT VERSION() AS version");
    const serverVersion = String(versionRows[0]?.version ?? "");

    const schemas =
      target.schemas && target.schemas.length > 0
        ? target.schemas
        : target.database
          ? [target.database]
          : [];
    if (schemas.length === 0) {
      throw new Error("请填写数据库名或至少一个 schema");
    }
    const multiSchema = schemas.length > 1;
    const placeholders = schemas.map(() => "?").join(", ");
    const keyOf = (schemaName: unknown, tableName: unknown): string => {
      const table = String(tableName);
      return multiSchema ? `${String(schemaName)}.${table}` : table;
    };

    const [tableRows] = await connection.query<RowDataPacket[]>(
      `SELECT TABLE_SCHEMA AS tableSchema, TABLE_NAME AS tableName, TABLE_COMMENT AS tableComment
         FROM information_schema.TABLES
        WHERE TABLE_SCHEMA IN (${placeholders}) AND TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_SCHEMA, TABLE_NAME
        LIMIT ${Math.trunc(target.maxTables ?? MAX_TABLES)}`,
      schemas,
    );

    const [columnRows] = await connection.query<RowDataPacket[]>(
      `SELECT TABLE_SCHEMA AS tableSchema, TABLE_NAME AS tableName, COLUMN_NAME AS columnName,
              DATA_TYPE AS dataType, IS_NULLABLE AS isNullable, COLUMN_KEY AS columnKey,
              COLUMN_COMMENT AS columnComment
         FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA IN (${placeholders})
        ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
      schemas,
    );

    const [fkRows] = await connection.query<RowDataPacket[]>(
      `SELECT TABLE_SCHEMA AS tableSchema, TABLE_NAME AS tableName, COLUMN_NAME AS columnName,
              REFERENCED_TABLE_SCHEMA AS refTableSchema, REFERENCED_TABLE_NAME AS refTable,
              REFERENCED_COLUMN_NAME AS refColumn
         FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA IN (${placeholders}) AND REFERENCED_TABLE_NAME IS NOT NULL`,
      schemas,
    );

    const keptTables = selectTableNames(tableRows, (row) => keyOf(row.tableSchema, row.tableName), target.tables);
    const kept = keptTables.map((row) => ({
      key: keyOf(row.tableSchema, row.tableName),
      schemaName: String(row.tableSchema),
      tableName: String(row.tableName),
      comment: String(row.tableComment ?? ""),
    }));
    const keptKeys = new Set(kept.map((item) => item.key));

    const columnsByKey = new Map<string, SampleColumn[]>();
    for (const row of columnRows) {
      const key = keyOf(row.tableSchema, row.tableName);
      if (!keptKeys.has(key)) {
        continue;
      }
      const list = columnsByKey.get(key) ?? [];
      list.push({
        name: String(row.columnName),
        type: String(row.dataType),
        primaryKey: String(row.columnKey).toUpperCase() === "PRI",
      });
      columnsByKey.set(key, list);
    }

    const samplingMode = target.sampling ?? "standard";
    const sampleLimit = SAMPLE_ROW_LIMITS[samplingMode];
    const samples = new Map<string, string[][]>();
    let sampledRows = 0;
    for (const item of target.skipSamples
      ? []
      : kept.slice(0, SAMPLE_TABLE_LIMITS[samplingMode])) {
      if (sampledRows >= MAX_SAMPLED_ROWS) {
        break;
      }
      const columns = pickSampleColumns(columnsByKey.get(item.key) ?? []);
      if (columns.length === 0) {
        samples.set(item.key, []);
        continue;
      }
      const selectList = columns.map((name) => quoteSampleIdentifier(name, "mysql")).join(", ");
      const from = quoteSampleIdentifier(item.schemaName, "mysql") + "." + quoteSampleIdentifier(item.tableName, "mysql");
      try {
        const [rows] = await connection.query<RowDataPacket[]>(`SELECT ${selectList} FROM ${from} LIMIT ${sampleLimit}`);
        samples.set(item.key, toSamples(rows, columns));
        sampledRows += rows.length;
      } catch {
        // 单表抽样失败（权限/大字段）不影响整体内省。
        samples.set(item.key, []);
      }
    }

    const schema = buildSchemaFromMetadata({
      dialect: "mysql",
      tables: kept.map((item) => ({
        name: item.key,
        comment: item.comment,
        samples: samples.get(item.key) ?? [],
      })),
      columns: columnRows
        .filter((row) => keptKeys.has(keyOf(row.tableSchema, row.tableName)))
        .map((row) => ({
          table: keyOf(row.tableSchema, row.tableName),
          name: String(row.columnName),
          type: String(row.dataType),
          comment: String(row.columnComment ?? ""),
          nullable: String(row.isNullable).toUpperCase() === "YES",
          primaryKey: String(row.columnKey).toUpperCase() === "PRI",
        })),
      foreignKeys: fkRows
        .filter((row) => keptKeys.has(keyOf(row.tableSchema, row.tableName)))
        .map((row) => ({
          table: keyOf(row.tableSchema, row.tableName),
          column: String(row.columnName),
          refTable: keyOf(row.refTableSchema ?? row.tableSchema, row.refTable),
          refColumn: String(row.refColumn),
        })),
    });

    return {
      schema,
      scannedTables: schema.tables.length,
      serverVersion,
      sampling: { mode: samplingMode, tables: target.skipSamples ? 0 : samples.size, rows: sampledRows },
    };
  } finally {
    await connection.end().catch(() => undefined);
  }
}

async function introspectPostgres(target: IntrospectTarget): Promise<IntrospectResult> {
  const schemas =
    target.schemas && target.schemas.length > 0 ? target.schemas : [target.schema ?? "public"];
  const multiSchema = schemas.length > 1;
  const keyOf = (schemaName: string, tableName: string): string =>
    multiSchema ? `${schemaName}.${tableName}` : tableName;

  const client = new Client({
    host: target.host,
    port: target.port,
    database: target.database,
    user: target.user,
    password: target.password,
    connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
    query_timeout: QUERY_TIMEOUT_MS,
    ssl: postgresSslOptions(target),
  });

  await client.connect();
  try {
    await client.query("SET default_transaction_read_only = on").catch(() => undefined);
    await client.query("SET statement_timeout = 15000").catch(() => undefined);

    const version = await client.query<{ version: string }>("SELECT version() AS version");
    const serverVersion = String(version.rows[0]?.version ?? "");

    const tableResult = await client.query<{
      schema_name: string;
      table_name: string;
      comment: string | null;
    }>(
      `SELECT n.nspname AS schema_name, c.relname AS table_name, obj_description(c.oid) AS comment
         FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY($1) AND c.relkind = 'r'
        ORDER BY n.nspname, c.relname
        LIMIT $2`,
      [schemas, target.maxTables ?? MAX_TABLES],
    );

    const columnResult = await client.query<{
      schema_name: string;
      table_name: string;
      column_name: string;
      data_type: string;
      is_nullable: string;
      comment: string | null;
    }>(
      `SELECT n.nspname AS schema_name, c.relname AS table_name, a.attname AS column_name,
              format_type(a.atttypid, a.atttypmod) AS data_type,
              CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable,
              col_description(a.attrelid, a.attnum) AS comment
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY($1) AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind = 'r'
        ORDER BY n.nspname, c.relname, a.attnum`,
      [schemas],
    );

    const pkResult = await client.query<{ schema_name: string; table_name: string; column_name: string }>(
      `SELECT tc.table_schema AS schema_name, tc.table_name, kcu.column_name
         FROM information_schema.table_constraints tc
         JOIN information_schema.key_column_usage kcu
           ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
        WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = ANY($1)`,
      [schemas],
    );

    const fkResult = await client.query<{
      schema_name: string;
      table_name: string;
      column_name: string;
      ref_schema: string;
      ref_table: string;
      ref_column: string;
    }>(
      `SELECT tc.table_schema AS schema_name, tc.table_name, kcu.column_name,
              ccu.table_schema AS ref_schema, ccu.table_name AS ref_table, ccu.column_name AS ref_column
         FROM information_schema.table_constraints tc
         JOIN information_schema.key_column_usage kcu
           ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
         JOIN information_schema.constraint_column_usage ccu
           ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema
        WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_schema = ANY($1)`,
      [schemas],
    );

    const primaryKeys = new Set(
      pkResult.rows.map((row) => `${keyOf(row.schema_name, row.table_name)}.${row.column_name}`),
    );
    const keptTables = selectTableNames(
      tableResult.rows,
      (row) => keyOf(row.schema_name, row.table_name),
      target.tables,
    );
    const kept = keptTables.map((row) => ({
      key: keyOf(row.schema_name, row.table_name),
      schemaName: row.schema_name,
      tableName: row.table_name,
      comment: row.comment ?? "",
    }));
    const keptKeys = new Set(kept.map((item) => item.key));

    const columnsByKey = new Map<string, SampleColumn[]>();
    for (const row of columnResult.rows) {
      const key = keyOf(row.schema_name, row.table_name);
      if (!keptKeys.has(key)) {
        continue;
      }
      const list = columnsByKey.get(key) ?? [];
      list.push({
        name: row.column_name,
        type: row.data_type,
        primaryKey: primaryKeys.has(`${key}.${row.column_name}`),
      });
      columnsByKey.set(key, list);
    }

    const samplingMode = target.sampling ?? "standard";
    const sampleLimit = SAMPLE_ROW_LIMITS[samplingMode];
    const samples = new Map<string, string[][]>();
    let sampledRows = 0;
    for (const item of target.skipSamples
      ? []
      : kept.slice(0, SAMPLE_TABLE_LIMITS[samplingMode])) {
      if (sampledRows >= MAX_SAMPLED_ROWS) {
        break;
      }
      const columns = pickSampleColumns(columnsByKey.get(item.key) ?? []);
      if (columns.length === 0) {
        samples.set(item.key, []);
        continue;
      }
      const selectList = columns.map((name) => quoteSampleIdentifier(name, "postgres")).join(", ");
      const from = quoteSampleIdentifier(item.schemaName, "postgres") + "." + quoteSampleIdentifier(item.tableName, "postgres");
      try {
        const rows = await client.query<Record<string, unknown>>(`SELECT ${selectList} FROM ${from} LIMIT ${sampleLimit}`);
        samples.set(item.key, toSamples(rows.rows, columns));
        sampledRows += rows.rows.length;
      } catch {
        samples.set(item.key, []);
      }
    }

    const schema = buildSchemaFromMetadata({
      dialect: "postgres",
      tables: kept.map((item) => ({
        name: item.key,
        comment: item.comment,
        samples: samples.get(item.key) ?? [],
      })),
      columns: columnResult.rows
        .filter((row) => keptKeys.has(keyOf(row.schema_name, row.table_name)))
        .map((row) => ({
          table: keyOf(row.schema_name, row.table_name),
          name: row.column_name,
          type: row.data_type,
          comment: row.comment ?? "",
          nullable: row.is_nullable === "YES",
          primaryKey: primaryKeys.has(`${keyOf(row.schema_name, row.table_name)}.${row.column_name}`),
        })),
      foreignKeys: fkResult.rows
        .filter((row) => keptKeys.has(keyOf(row.schema_name, row.table_name)))
        .map((row) => ({
          table: keyOf(row.schema_name, row.table_name),
          column: row.column_name,
          refTable: keyOf(row.ref_schema, row.ref_table),
          refColumn: row.ref_column,
        })),
    });

    return {
      schema,
      scannedTables: schema.tables.length,
      serverVersion,
      sampling: { mode: samplingMode, tables: target.skipSamples ? 0 : samples.size, rows: sampledRows },
    };
  } finally {
    await client.end().catch(() => undefined);
  }
}


/** 按方言分派到具体的内省实现。 */
async function runIntrospectOnce(target: IntrospectTarget): Promise<IntrospectResult> {
  switch (target.dialect) {
    case "mysql":
      return introspectMySql(target);
    case "postgres":
      return introspectPostgres(target);
    case "sqlserver":
      return introspectSqlServer(target);
    case "oracle":
      return introspectOracle(target);
    case "dameng":
      return introspectDameng(target);
    case "hana":
      return introspectHana(target);
    default:
      throw new Error(`暂不支持的数据库类型：${String(target.dialect)}`);
  }
}

async function runIntrospect(target: IntrospectTarget): Promise<IntrospectResult> {
  return withEffectiveTarget(target, runIntrospectOnce);
}

/** 只连一次、跑一条查询，用于界面上的「测试连接」。 */
export type IntrospectTableSummary = { name: string; schema?: string; comment?: string; columns: number };

/**
 * Light-weight table listing (metadata only, no sampling) used to let the user
 * pick tables before generating the ontology.
 */
export async function listIntrospectTables(
  target: IntrospectTarget,
): Promise<
  { ok: true; tables: IntrospectTableSummary[]; serverVersion: string } | { ok: false; error: string }
> {
  try {
    const result = await runIntrospect({ ...target, skipSamples: true });
    return {
      ok: true,
      serverVersion: result.serverVersion,
      tables: result.schema.tables.map((table) => {
        const dot = table.name.indexOf(".");
        return {
          name: table.name,
          schema: dot > 0 ? table.name.slice(0, dot) : undefined,
          comment: table.comment,
          columns: table.columns.length,
        };
      }),
    };
  } catch (error) {
    return { ok: false, error: sanitizeDbError(error) };
  }
}

export async function testIntrospectConnection(
  target: IntrospectTarget,
): Promise<{ ok: true; serverVersion: string; tables: number } | { ok: false; error: string }> {
  try {
    const result = await runIntrospect(target);
    return { ok: true, serverVersion: result.serverVersion, tables: result.scannedTables };
  } catch (error) {
    return { ok: false, error: sanitizeDbError(error) };
  }
}

export async function introspectSchema(
  target: IntrospectTarget,
): Promise<{ ok: true; result: IntrospectResult } | { ok: false; error: string }> {
  try {
    const result = await runIntrospect(target);
    return { ok: true, result };
  } catch (error) {
    return { ok: false, error: sanitizeDbError(error) };
  }
}

/** 把驱动错误转成界面可读信息，并去掉可能出现的连接串/密码片段。 */
export function sanitizeDbError(error: unknown): string {
  const raw = error instanceof Error ? error.message : String(error);
  return raw
    .replace(/password[^,;)\s]*/gi, "password")
    .replace(/\b(?:pwd|passwd)=\S+/gi, "pwd=***")
    .slice(0, 300);
}

/** 一列对齐映射：把来源列 column 暴露成视图列 property（= 本体属性名）。 */
export type AlignmentViewColumn = { column?: string; property: string };

export type AlignmentView = {
  /** 视图名（同时用作平台资源名）。 */
  viewName: string;
  /** 来源表名。 */
  tableName: string;
  columns: AlignmentViewColumn[];
};

export type AlignmentViewResult = {
  created: string[];
  failed: Array<{ viewName: string; error: string }>;
};

/** 只允许常规标识符，避免把用户输入拼进 DDL 造成注入。 */
const SAFE_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;

function quoteIdentifier(raw: string, dialect: IntrospectDialect): string {
  if (dialect === "mysql") return `\`${raw.split("`").join("``")}\``;
  if (dialect === "sqlserver") return `[${raw.split("]").join("]]")}]`;
  return `"${raw.split('"').join('""')}"`;
}

/**
 * 生成对齐视图的 DDL（纯函数，便于单测）。
 * 目的：平台 0.1.5/0.2.1 都不接受 data_properties[].mapped_field，
 * 只能让资源列名与本体属性名一致，从而走平台「同名列」隐式绑定。
 */
export function buildAlignmentViewSql(
  view: AlignmentView,
  dialect: IntrospectDialect,
  database?: string,
): { drop: string; create: string } | { error: string } {
  if (!SAFE_IDENTIFIER.test(view.viewName)) return { error: `视图名不合法：${view.viewName}` };
  if (!SAFE_IDENTIFIER.test(view.tableName)) return { error: `表名不合法：${view.tableName}` };
  if (view.columns.length === 0) return { error: `视图 ${view.viewName} 没有列映射` };
  const seen = new Set<string>();
  for (const item of view.columns) {
    const column = item.column?.trim();
    if (column && !SAFE_IDENTIFIER.test(column)) return { error: `列名不合法：${column}` };
    if (!SAFE_IDENTIFIER.test(item.property)) return { error: `属性名不合法：${item.property}` };
    if (seen.has(item.property)) return { error: `属性名重复：${item.property}` };
    seen.add(item.property);
  }

  const prefix = database && SAFE_IDENTIFIER.test(database) ? `${quoteIdentifier(database, dialect)}.` : "";
  const target = `${prefix}${quoteIdentifier(view.viewName, dialect)}`;
  const source = `${prefix}${quoteIdentifier(view.tableName, dialect)}`;
  const selectList = view.columns
    .map((item) => {
      const column = item.column?.trim();
      const expression = column ? quoteIdentifier(column, dialect) : "NULL";
      return `${expression} AS ${quoteIdentifier(item.property, dialect)}`;
    })
    .join(", ");
  return {
    drop: `DROP VIEW IF EXISTS ${target}`,
    create: `CREATE VIEW ${target} AS SELECT ${selectList} FROM ${source}`,
  };
}

/**
 * 在业务库上创建/替换「列名对齐本体属性名」的视图（需要数据库写权限）。
 * 注意：这里刻意不设置只读会话，因为要执行 DDL；除固定模板外不接受任何 SQL。
 */
export async function createAlignmentViews(
  target: IntrospectTarget,
  views: AlignmentView[],
): Promise<AlignmentViewResult> {
  const created: string[] = [];
  const failed: Array<{ viewName: string; error: string }> = [];
  const statements: Array<{ viewName: string; drop: string; create: string }> = [];

  for (const view of views) {
    const built = buildAlignmentViewSql(view, target.dialect, target.database);
    if ("error" in built) {
      failed.push({ viewName: view.viewName, error: built.error });
      continue;
    }
    statements.push({ viewName: view.viewName, ...built });
  }
  if (statements.length === 0) return { created, failed };

  if (target.dialect !== "mysql" && target.dialect !== "postgres") {
    // 其余数据库的对齐视图需要专门语法（DBA 手工执行或后续版本支持），先给出明确提示。
    for (const statement of statements) {
      failed.push({
        viewName: statement.viewName,
        error: `${DIALECT_LABELS[target.dialect]} 暂不支持自动创建对齐视图，请手工建视图或用「数据接入包」`,
      });
    }
    return { created, failed };
  }

  if (target.dialect === "mysql") {
    const connection = await createConnection({
      host: target.host,
      port: target.port,
      database: target.database,
      user: target.user,
      password: target.password,
      connectTimeout: CONNECT_TIMEOUT_MS,
      multipleStatements: false,
    });
    try {
      for (const statement of statements) {
        try {
          await connection.query(statement.drop);
          await connection.query(statement.create);
          created.push(statement.viewName);
        } catch (error) {
          failed.push({ viewName: statement.viewName, error: sanitizeDbError(error) });
        }
      }
    } finally {
      await connection.end().catch(() => undefined);
    }
    return { created, failed };
  }

  const client = new Client({
    host: target.host,
    port: target.port,
    database: target.database,
    user: target.user,
    password: target.password,
    connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
    query_timeout: QUERY_TIMEOUT_MS,
  });
  await client.connect();
  try {
    for (const statement of statements) {
      try {
        await client.query(statement.drop);
        await client.query(statement.create);
        created.push(statement.viewName);
      } catch (error) {
        failed.push({ viewName: statement.viewName, error: sanitizeDbError(error) });
      }
    }
  } finally {
    await client.end().catch(() => undefined);
  }
  return { created, failed };
}
