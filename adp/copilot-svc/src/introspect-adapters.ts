/**
 * Additional read-only introspection adapters (SQL Server / Oracle / DM / SAP HANA).
 *
 * Only fixed metadata queries and `LIMIT n` samples are issued; user supplied SQL is never
 * executed. Drivers are loaded lazily so a missing optional dependency only fails the
 * dialect that needs it.
 */
import { createRequire } from "node:module";

import { buildSchemaFromMetadata, selectTableNames, type IntrospectResult, type IntrospectTarget } from "./introspect.js";
import type { Schema } from "./schema.js";

const MAX_TABLES = 200;
const MAX_SAMPLED_TABLES = 30;
const SAMPLE_ROWS = 5;
const CONNECT_TIMEOUT_MS = 8_000;

const requireModule = createRequire(import.meta.url);

type AnyRow = Record<string, unknown> | unknown[];

function readCell(row: AnyRow, name: string, index: number): unknown {
  if (Array.isArray(row)) return row[index];
  const direct = row[name];
  if (direct !== undefined) return direct;
  const lower = row[name.toLowerCase()];
  if (lower !== undefined) return lower;
  return row[name.toUpperCase()];
}

function readString(row: AnyRow, name: string, index: number): string {
  const value = readCell(row, name, index);
  if (value === null || value === undefined) return "";
  if (value instanceof Date) return value.toISOString();
  return String(value).trim();
}

function readBoolean(row: AnyRow, name: string, index: number, truthy: string): boolean {
  return readString(row, name, index).toUpperCase() === truthy;
}

function toSamples(rows: AnyRow[], columns: string[]): string[][] {
  return rows.map((row) =>
    columns.map((column, index) => {
      const value = readCell(row, column, index);
      if (value === null || value === undefined) return "";
      if (value instanceof Date) return value.toISOString();
      return String(value);
    }),
  );
}

function packSamples(samples: Map<string, string[][]>, tableName: string): string[][] {
  return samples.get(tableName) ?? [];
}

function requireDriver<T>(name: string): T {
  try {
    return requireModule(name) as T;
  } catch {
    throw new Error(`未安装 ${name} 驱动，无法连接该数据库`);
  }
}

/* ------------------------------------------------------------------ SQL Server */

type MssqlPool = {
  connect(): Promise<MssqlPool>;
  request(): {
    input(name: string, type: unknown, value: unknown): { query(sql: string): Promise<{ recordset: unknown[] }> };
    query(sql: string): Promise<{ recordset: unknown[] }>;
  };
  close(): Promise<void>;
};

type MssqlModule = {
  ConnectionPool: new (config: Record<string, unknown>) => MssqlPool;
  NVarChar: unknown;
};

function quoteSqlServer(name: string): string {
  return `[${name.split("]").join("]]")}]`;
}

export async function introspectSqlServer(target: IntrospectTarget): Promise<IntrospectResult> {
  const sql = requireDriver<MssqlModule>("mssql");
  const schemaName = target.schema ?? "dbo";
  const database = target.database ?? "";
  const pool = new sql.ConnectionPool({
    server: target.host,
    port: target.port,
    database: database || undefined,
    user: target.user,
    password: target.password,
    options: {
      encrypt: target.sslMode !== "disable",
      trustServerCertificate: !(target.sslMode ?? "prefer").startsWith("verify"),
      cryptoCredentialsDetails: target.sslCa ? { ca: target.sslCa } : undefined,
      connectTimeout: CONNECT_TIMEOUT_MS,
      requestTimeout: 15_000,
    },
    pool: { min: 0, max: 2, idleTimeoutMillis: 5_000 },
  });
  await pool.connect();

  try {
    const versionRows = (await pool.request().query("SELECT @@VERSION AS version")).recordset as AnyRow[];
    const serverVersion = readString(versionRows[0] ?? [], "version", 0).split("\n")[0] ?? "";

    const tableRows = (
      await pool
        .request()
        .input("schema", sql.NVarChar, schemaName)
        .query(
          `SELECT t.name AS tableName, CAST(ep.value AS nvarchar(max)) AS tableComment
             FROM sys.tables t
             JOIN sys.schemas s ON s.schema_id = t.schema_id
             LEFT JOIN sys.extended_properties ep
               ON ep.major_id = t.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description'
            WHERE s.name = @schema
            ORDER BY t.name`,
        )
    ).recordset as AnyRow[];

    const columnRows = (
      await pool
        .request()
        .input("schema", sql.NVarChar, schemaName)
        .query(
          `SELECT t.name AS tableName, c.name AS columnName, ty.name AS dataType,
                  c.is_nullable AS isNullable, CAST(ep.value AS nvarchar(max)) AS columnComment
             FROM sys.columns c
             JOIN sys.tables t ON t.object_id = c.object_id
             JOIN sys.schemas s ON s.schema_id = t.schema_id
             JOIN sys.types ty ON ty.user_type_id = c.user_type_id
             LEFT JOIN sys.extended_properties ep
               ON ep.major_id = c.object_id AND ep.minor_id = c.column_id AND ep.name = 'MS_Description'
            WHERE s.name = @schema
            ORDER BY t.name, c.column_id`,
        )
    ).recordset as AnyRow[];

    const pkRows = (
      await pool
        .request()
        .input("schema", sql.NVarChar, schemaName)
        .query(
          `SELECT t.name AS tableName, col.name AS columnName
             FROM sys.indexes i
             JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
             JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
             JOIN sys.tables t ON t.object_id = i.object_id
             JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE i.is_primary_key = 1 AND s.name = @schema`,
        )
    ).recordset as AnyRow[];

    const fkRows = (
      await pool
        .request()
        .input("schema", sql.NVarChar, schemaName)
        .query(
          `SELECT t.name AS tableName, c.name AS columnName, rt.name AS refTable, rc.name AS refColumn
             FROM sys.foreign_key_columns fkc
             JOIN sys.tables t ON t.object_id = fkc.parent_object_id
             JOIN sys.schemas s ON s.schema_id = t.schema_id
             JOIN sys.columns c ON c.object_id = fkc.parent_object_id AND c.column_id = fkc.parent_column_id
             JOIN sys.tables rt ON rt.object_id = fkc.referenced_object_id
             JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id
            WHERE s.name = @schema`,
        )
    ).recordset as AnyRow[];

    const keptTables = selectTableNames(tableRows, (row) => readString(row, "tableName", 0), target.tables);
    const tableNames = keptTables.map((row) => readString(row, "tableName", 0));
    const samples = new Map<string, string[][]>();
    for (const tableName of target.skipSamples ? [] : tableNames.slice(0, MAX_SAMPLED_TABLES)) {
      const columns = columnRows
        .filter((row) => readString(row, "tableName", 0) === tableName)
        .map((row) => readString(row, "columnName", 1));
      try {
        const rows = (
          await pool.request().query(`SELECT TOP ${SAMPLE_ROWS} * FROM ${quoteSqlServer(schemaName)}.${quoteSqlServer(tableName)}`)
        ).recordset as AnyRow[];
        samples.set(tableName, toSamples(rows, columns));
      } catch {
        samples.set(tableName, []);
      }
    }

    const schema = buildSchemaFromMetadata({
      dialect: "mssql",
      tables: keptTables.map((row) => ({
        name: readString(row, "tableName", 0),
        comment: readString(row, "tableComment", 1),
        samples: packSamples(samples, readString(row, "tableName", 0)),
      })),
      columns: columnRows.map((row) => ({
        table: readString(row, "tableName", 0),
        name: readString(row, "columnName", 1),
        type: readString(row, "dataType", 2),
        comment: readString(row, "columnComment", 4),
        nullable: readBoolean(row, "isNullable", 3, "1") || readBoolean(row, "isNullable", 3, "TRUE"),
        primaryKey: false,
      })),
      foreignKeys: fkRows.map((row) => ({
        table: readString(row, "tableName", 0),
        column: readString(row, "columnName", 1),
        refTable: readString(row, "refTable", 2),
        refColumn: readString(row, "refColumn", 3),
      })),
    });
    markPrimaryKeys(
      schema,
      pkRows.map((row) => `${readString(row, "tableName", 0)}.${readString(row, "columnName", 1)}`),
    );

    return { schema, scannedTables: schema.tables.length, serverVersion };
  } finally {
    await pool.close().catch(() => undefined);
  }
}

/* -------------------------------------------------------------- Oracle / DM */

type OracleLikeConnection = {
  execute(
    sql: string,
    binds?: Record<string, unknown>,
    options?: Record<string, unknown>,
  ): Promise<{ rows?: AnyRow[] }>;
  close(): Promise<void>;
};

type OracleLikeModule = {
  getConnection(attributes: Record<string, unknown>): Promise<OracleLikeConnection>;
  OUT_FORMAT_OBJECT?: number;
  __isDM?: boolean;
};

function requireOracleLike(target: IntrospectTarget): { module: OracleLikeModule; service: string } {
  if (target.dialect === "dameng") {
    const dmdb = requireDriver<{ dmdb?: OracleLikeModule } & OracleLikeModule>("dmdb");
    const module = (dmdb.dmdb ?? dmdb) as OracleLikeModule;
    module.__isDM = true;
    return { module, service: "" };
  }
  return { module: requireDriver<OracleLikeModule>("oracledb"), service: target.database ?? "" };
}

function markPrimaryKeys(schema: Schema, keys: string[]): void {
  const wanted = new Set(keys);
  for (const table of schema.tables) {
    for (const column of table.columns) {
      if (wanted.has(`${table.name}.${column.name}`)) column.primaryKey = true;
    }
  }
}

async function introspectOracleLike(
  target: IntrospectTarget,
  dialect: "oracle" | "dameng",
): Promise<IntrospectResult> {
  const { module, service } = requireOracleLike(target);
  const owner = (target.schema ?? target.user).toUpperCase();
  const connectString = service ? `${target.host}:${target.port}/${service}` : `${target.host}:${target.port}`;
  const connection = await module.getConnection({
    user: target.user,
    password: target.password,
    connectString,
    ...(dialect === "dameng" && target.schema ? { schema: target.schema } : {}),
  });

  const run = async (sql: string, binds?: Record<string, unknown>): Promise<AnyRow[]> => {
    const options: Record<string, unknown> = { maxRows: 5000 };
    if (module.OUT_FORMAT_OBJECT) options.outFormat = module.OUT_FORMAT_OBJECT;
    const result = await connection.execute(sql, binds ?? {}, options);
    return (result.rows ?? []) as AnyRow[];
  };

  try {
    const versionRows = await run("SELECT banner AS version FROM v$version WHERE ROWNUM = 1").catch(() => [] as AnyRow[]);
    const serverVersion = readString(versionRows[0] ?? [], "version", 0);

    const tableRows = await run(
      `SELECT t.table_name AS tableName, c.comments AS tableComment
         FROM all_tables t
         LEFT JOIN all_tab_comments c ON c.owner = t.owner AND c.table_name = t.table_name
        WHERE t.owner = :owner AND t.table_name NOT LIKE 'BIN$%'
        ORDER BY t.table_name
        FETCH FIRST ${target.maxTables ?? MAX_TABLES} ROWS ONLY`,
      { owner },
    );

    const columnRows = await run(
      `SELECT c.table_name AS tableName, c.column_name AS columnName, c.data_type AS dataType,
              c.nullable AS isNullable, cm.comments AS columnComment
         FROM all_tab_columns c
         LEFT JOIN all_col_comments cm
           ON cm.owner = c.owner AND cm.table_name = c.table_name AND cm.column_name = c.column_name
        WHERE c.owner = :owner
        ORDER BY c.table_name, c.column_id`,
      { owner },
    );

    const pkRows = await run(
      `SELECT c.table_name AS tableName, cc.column_name AS columnName
         FROM all_constraints c
         JOIN all_cons_columns cc
           ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
        WHERE c.owner = :owner AND c.constraint_type = 'P'`,
      { owner },
    );

    const fkRows = await run(
      `SELECT c.table_name AS tableName, cc.column_name AS columnName,
              rc.table_name AS refTable, rcc.column_name AS refColumn
         FROM all_constraints c
         JOIN all_cons_columns cc
           ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
         JOIN all_constraints rc
           ON rc.owner = c.r_owner AND rc.constraint_name = c.r_constraint_name
         JOIN all_cons_columns rcc
           ON rcc.owner = rc.owner AND rcc.constraint_name = rc.constraint_name AND rcc.position = cc.position
        WHERE c.owner = :owner AND c.constraint_type = 'R'`,
      { owner },
    );

    const keptTables = selectTableNames(tableRows, (row) => readString(row, "tableName", 0), target.tables);
    const tableNames = keptTables.map((row) => readString(row, "tableName", 0));
    const samples = new Map<string, string[][]>();
    for (const tableName of target.skipSamples ? [] : tableNames.slice(0, MAX_SAMPLED_TABLES)) {
      const columns = columnRows.filter((row) => readString(row, "tableName", 0) === tableName).map((row) => readString(row, "columnName", 1));
      try {
        const rows = await run(`SELECT * FROM "${owner.split('"').join('""')}"."${tableName.split('"').join('""')}" WHERE ROWNUM <= ${SAMPLE_ROWS}`);
        samples.set(tableName, toSamples(rows, columns));
      } catch {
        samples.set(tableName, []);
      }
    }

    const schema = buildSchemaFromMetadata({
      dialect,
      tables: keptTables.map((row) => ({
        name: readString(row, "tableName", 0),
        comment: readString(row, "tableComment", 1),
        samples: packSamples(samples, readString(row, "tableName", 0)),
      })),
      columns: columnRows.map((row) => ({
        table: readString(row, "tableName", 0),
        name: readString(row, "columnName", 1),
        type: readString(row, "dataType", 2),
        comment: readString(row, "columnComment", 4),
        nullable: readBoolean(row, "isNullable", 3, "Y"),
        primaryKey: false,
      })),
      foreignKeys: fkRows.map((row) => ({
        table: readString(row, "tableName", 0),
        column: readString(row, "columnName", 1),
        refTable: readString(row, "refTable", 2),
        refColumn: readString(row, "refColumn", 3),
      })),
    });
    markPrimaryKeys(
      schema,
      pkRows.map((row) => `${readString(row, "tableName", 0)}.${readString(row, "columnName", 1)}`),
    );

    return { schema, scannedTables: schema.tables.length, serverVersion };
  } finally {
    await connection.close().catch(() => undefined);
  }
}

export function introspectOracle(target: IntrospectTarget): Promise<IntrospectResult> {
  return introspectOracleLike(target, "oracle");
}

export function introspectDameng(target: IntrospectTarget): Promise<IntrospectResult> {
  return introspectOracleLike(target, "dameng");
}

/* ------------------------------------------------------------------- SAP HANA */

type HanaClient = {
  connect(callback: (error: Error | null) => void): void;
  exec(sql: string, callback: (error: Error | null, rows?: unknown[]) => void): void;
  end(callback?: (error: Error | null) => void): void;
  disconnect?(callback?: (error: Error | null) => void): void;
};

type HdbModule = { createClient(options: Record<string, unknown>): HanaClient };

function hanaExec(client: HanaClient, sql: string): Promise<AnyRow[]> {
  return new Promise((resolve, reject) => {
    client.exec(sql, (error, rows) => {
      if (error) reject(error);
      else resolve((rows ?? []) as AnyRow[]);
    });
  });
}

export async function introspectHana(target: IntrospectTarget): Promise<IntrospectResult> {
  const hdb = requireDriver<HdbModule>("hdb");
  const schemaName = (target.schema ?? target.user).toUpperCase();
  const client = hdb.createClient({
    host: target.host,
    port: target.port,
    user: target.user,
    password: target.password,
    connectTimeout: CONNECT_TIMEOUT_MS,
  });

  await new Promise<void>((resolve, reject) => {
    client.connect((error) => (error ? reject(error) : resolve()));
  });

  try {
    const versionRows = await hanaExec(client, "SELECT VERSION AS version FROM SYS.M_DATABASE").catch(() => [] as AnyRow[]);
    const serverVersion = readString(versionRows[0] ?? [], "version", 0);

    const tableRows = await hanaExec(
      client,
      `SELECT TOP ${target.maxTables ?? MAX_TABLES} t.table_name AS tableName, c.comments AS tableComment
         FROM SYS.TABLES t
         LEFT JOIN SYS.COMMENTS c
           ON c.schema_name = t.schema_name AND c.object_name = t.table_name AND c.object_type = 'TABLE'
        WHERE t.schema_name = '${schemaName.split("'").join("''")}'
        ORDER BY t.table_name`,
    );

    const columnRows = await hanaExec(
      client,
      `SELECT c.table_name AS tableName, c.column_name AS columnName, c.data_type_name AS dataType,
              c.is_nullable AS isNullable, cm.comments AS columnComment
         FROM SYS.TABLE_COLUMNS c
         LEFT JOIN SYS.COMMENTS cm
           ON cm.schema_name = c.schema_name AND cm.object_name = c.table_name
          AND cm.object_type = 'COLUMN' AND cm.column_name = c.column_name
        WHERE c.schema_name = '${schemaName.split("'").join("''")}'
        ORDER BY c.table_name, c.position`,
    );

    const pkRows = await hanaExec(
      client,
      `SELECT con.table_name AS tableName, cc.column_name AS columnName
         FROM SYS.CONSTRAINTS con
         JOIN SYS.CONSTRAINT_COLUMNS cc
           ON cc.constraint_name = con.constraint_name AND cc.schema_name = con.schema_name
        WHERE con.schema_name = '${schemaName.split("'").join("''")}' AND con.constraint_type = 'PRIMARY KEY'`,
    );

    const fkRows = await hanaExec(
      client,
      `SELECT rel.table_name AS tableName, cc.column_name AS columnName,
              rc.ref_table_name AS refTable, rcc.column_name AS refColumn
         FROM SYS.REFERENTIAL_CONSTRAINTS rel
         JOIN SYS.CONSTRAINT_COLUMNS cc
           ON cc.constraint_name = rel.constraint_name AND cc.schema_name = rel.schema_name
         JOIN SYS.REFERENTIAL_CONSTRAINTS rcc
           ON rcc.constraint_name = rel.unique_constraint_name AND rcc.schema_name = rel.schema_name
        WHERE rel.schema_name = '${schemaName.split("'").join("''")}'`,
    ).catch(() => [] as AnyRow[]);

    const keptTables = selectTableNames(tableRows, (row) => readString(row, "tableName", 0), target.tables);
    const tableNames = keptTables.map((row) => readString(row, "tableName", 0));
    const samples = new Map<string, string[][]>();
    for (const tableName of target.skipSamples ? [] : tableNames.slice(0, MAX_SAMPLED_TABLES)) {
      const columns = columnRows.filter((row) => readString(row, "tableName", 0) === tableName).map((row) => readString(row, "columnName", 1));
      try {
        const rows = await hanaExec(
          client,
          `SELECT * FROM "${schemaName.split('"').join('""')}"."${tableName.split('"').join('""')}" LIMIT ${SAMPLE_ROWS}`,
        );
        samples.set(tableName, toSamples(rows, columns));
      } catch {
        samples.set(tableName, []);
      }
    }

    const schema = buildSchemaFromMetadata({
      dialect: "hana",
      tables: keptTables.map((row) => ({
        name: readString(row, "tableName", 0),
        comment: readString(row, "tableComment", 1),
        samples: packSamples(samples, readString(row, "tableName", 0)),
      })),
      columns: columnRows.map((row) => ({
        table: readString(row, "tableName", 0),
        name: readString(row, "columnName", 1),
        type: readString(row, "dataType", 2),
        comment: readString(row, "columnComment", 4),
        nullable: readBoolean(row, "isNullable", 3, "TRUE"),
        primaryKey: false,
      })),
      foreignKeys: fkRows.map((row) => ({
        table: readString(row, "tableName", 0),
        column: readString(row, "columnName", 1),
        refTable: readString(row, "refTable", 2),
        refColumn: readString(row, "refColumn", 3),
      })),
    });
    markPrimaryKeys(
      schema,
      pkRows.map((row) => `${readString(row, "tableName", 0)}.${readString(row, "columnName", 1)}`),
    );

    return { schema, scannedTables: schema.tables.length, serverVersion };
  } finally {
    client.end(() => undefined);
  }
}
