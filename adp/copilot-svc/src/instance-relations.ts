/**
 * 实例关系持久化（M4）：人工维护/文件导入的实例级关系，独立于对象属性存在。
 * 存储：openbkn 库 t_instance_relation；未配置 COPILOT_MYSQL_URL 时自动禁用。
 */
import { createPool, type Pool, type RowDataPacket } from "mysql2/promise";

import {
  applyInstanceRelationEdit,
  restoreInstanceRelation as restoreRelationValues,
  type EditableInstanceRelation,
  type InstanceRelationEdit,
} from "./instance-relation-edit.js";

export type InstanceRelation = EditableInstanceRelation & {
  id: string;
  networkId: string;
  createdAt?: string;
};

const TABLE = "t_instance_relation";
let pool: Pool | null = null;
let ready = false;

export function instanceRelationsEnabled(): boolean {
  return Boolean(process.env.COPILOT_MYSQL_URL);
}

async function getPool(): Promise<Pool> {
  if (!pool) {
    pool = createPool({
      uri: process.env.COPILOT_MYSQL_URL,
      connectionLimit: 4,
      connectTimeout: 8000,
    });
  }
  if (!ready) {
    await pool.query(`CREATE TABLE IF NOT EXISTS ${TABLE} (
      f_id varchar(64) NOT NULL,
      f_network_id varchar(64) NOT NULL,
      f_relation_type_id varchar(64) NOT NULL,
      f_source_type_id varchar(64) NOT NULL,
      f_source_instance_id varchar(255) NOT NULL,
      f_target_type_id varchar(64) NOT NULL,
      f_target_instance_id varchar(255) NOT NULL,
      f_properties json NULL,
      f_created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (f_id),
      UNIQUE KEY uk_inst_rel (f_network_id, f_relation_type_id, f_source_instance_id, f_target_instance_id),
      KEY idx_inst_rel_network (f_network_id)
    )`);
    await ensureColumn(pool, "f_valid_from", "datetime NULL");
    await ensureColumn(pool, "f_valid_to", "datetime NULL");
    await ensureColumn(pool, "f_manual_edited", "tinyint(1) NOT NULL DEFAULT 0");
    await ensureColumn(pool, "f_source_snapshot", "json NULL");
    ready = true;
  }
  return pool;
}

/** 旧库补列：MySQL 没有 ADD COLUMN IF NOT EXISTS，先查 information_schema。 */
async function ensureColumn(
  conn: Pool,
  column: string,
  ddl: string,
): Promise<void> {
  const [rows] = await conn.query<RowDataPacket[]>(
    `SELECT COUNT(*) AS c FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`,
    [TABLE, column],
  );
  if (Number(rows[0]?.c ?? 0) === 0) {
    await conn.query(`ALTER TABLE ${TABLE} ADD COLUMN ${column} ${ddl}`);
  }
}

function newId(): string {
  return `ir_${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;
}

function toMysqlDateTime(value?: string | null): string | null {
  if (!value) return null;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`无效的关系有效期：${value}`);
  }
  return date.toISOString().slice(0, 19).replace("T", " ");
}

function parseJsonObject(value: unknown): Record<string, unknown> | undefined {
  if (value == null || value === "") return undefined;
  const parsed =
    typeof value === "string"
      ? (JSON.parse(value) as Record<string, unknown>)
      : (value as Record<string, unknown>);
  return parsed && typeof parsed === "object" ? parsed : undefined;
}

function sourceSnapshotOf(item: EditableInstanceRelation): EditableInstanceRelation {
  return {
    relationTypeId: item.relationTypeId,
    sourceTypeId: item.sourceTypeId,
    sourceInstanceId: item.sourceInstanceId,
    targetTypeId: item.targetTypeId,
    targetInstanceId: item.targetInstanceId,
    properties: item.properties ? { ...item.properties } : undefined,
    validFrom: item.validFrom ?? null,
    validTo: item.validTo ?? null,
    manualEdited: false,
  };
}

function rowToInstanceRelation(row: RowDataPacket): InstanceRelation {
  const sourceValues = parseJsonObject(row.f_source_snapshot);
  return {
    id: String(row.f_id),
    networkId: String(row.f_network_id),
    relationTypeId: String(row.f_relation_type_id),
    sourceTypeId: String(row.f_source_type_id),
    sourceInstanceId: String(row.f_source_instance_id),
    targetTypeId: String(row.f_target_type_id),
    targetInstanceId: String(row.f_target_instance_id),
    properties: parseJsonObject(row.f_properties),
    validFrom: row.f_valid_from ? new Date(row.f_valid_from).toISOString() : null,
    validTo: row.f_valid_to ? new Date(row.f_valid_to).toISOString() : null,
    manualEdited: Boolean(Number(row.f_manual_edited ?? 0)),
    sourceValues: sourceValues as EditableInstanceRelation | undefined,
    createdAt: row.f_created_at ? new Date(row.f_created_at).toISOString() : undefined,
  };
}

async function getInstanceRelation(
  networkId: string,
  id: string,
): Promise<InstanceRelation | null> {
  if (!instanceRelationsEnabled()) return null;
  const conn = await getPool();
  const [rows] = await conn.query<RowDataPacket[]>(
    `SELECT * FROM ${TABLE} WHERE f_id = ? AND f_network_id = ? LIMIT 1`,
    [id, networkId],
  );
  return rows[0] ? rowToInstanceRelation(rows[0]) : null;
}

export async function listInstanceRelations(
  networkId: string,
  asOf?: string,
): Promise<InstanceRelation[]> {
  if (!instanceRelationsEnabled()) return [];
  const conn = await getPool();
  const params: unknown[] = [networkId];
  let sql = `SELECT * FROM ${TABLE} WHERE f_network_id = ?`;
  if (asOf) {
    sql +=
      " AND (f_valid_from IS NULL OR f_valid_from <= ?) AND (f_valid_to IS NULL OR f_valid_to >= ?)";
    params.push(asOf, asOf);
  }
  sql += " ORDER BY f_created_at DESC";
  const [rows] = await conn.query<RowDataPacket[]>(sql, params);
  return rows.map(rowToInstanceRelation);
}

export async function addInstanceRelations(
  networkId: string,
  items: Array<Omit<InstanceRelation, "id" | "networkId">>,
): Promise<number> {
  if (!instanceRelationsEnabled()) {
    throw new Error("实例关系持久化未开启（缺少 COPILOT_MYSQL_URL）");
  }
  if (items.length === 0) return 0;
  const conn = await getPool();
  let written = 0;
  for (const item of items) {
    const [result] = await conn.query(
      `INSERT INTO ${TABLE} (f_id, f_network_id, f_relation_type_id, f_source_type_id, f_source_instance_id, f_target_type_id, f_target_instance_id, f_properties, f_valid_from, f_valid_to, f_manual_edited, f_source_snapshot)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
       ON DUPLICATE KEY UPDATE
         f_source_snapshot = VALUES(f_source_snapshot),
         f_properties = IF(f_manual_edited = 1, f_properties, VALUES(f_properties)),
         f_valid_from = IF(f_manual_edited = 1, f_valid_from, VALUES(f_valid_from)),
         f_valid_to = IF(f_manual_edited = 1, f_valid_to, VALUES(f_valid_to))`,
      [
        newId(),
        networkId,
        item.relationTypeId,
        item.sourceTypeId,
        item.sourceInstanceId,
        item.targetTypeId,
        item.targetInstanceId,
        item.properties ? JSON.stringify(item.properties) : null,
        toMysqlDateTime(item.validFrom),
        toMysqlDateTime(item.validTo),
        JSON.stringify(sourceSnapshotOf(item)),
      ],
    );
    written += Number((result as { affectedRows?: number }).affectedRows ?? 1);
  }
  return written;
}

export async function deleteInstanceRelation(
  networkId: string,
  id: string,
): Promise<boolean> {
  if (!instanceRelationsEnabled()) return false;
  const conn = await getPool();
  const [result] = await conn.query(
    `DELETE FROM ${TABLE} WHERE f_id = ? AND f_network_id = ?`,
    [id, networkId],
  );
  return Number((result as { affectedRows?: number }).affectedRows ?? 0) > 0;
}

export async function updateInstanceRelation(
  networkId: string,
  id: string,
  patch: InstanceRelationEdit,
): Promise<InstanceRelation | null> {
  if (!instanceRelationsEnabled()) return null;
  const current = await getInstanceRelation(networkId, id);
  if (!current) return null;
  const next = applyInstanceRelationEdit(current, patch);
  const conn = await getPool();
  await conn.query(
    `UPDATE ${TABLE}
        SET f_relation_type_id = ?,
            f_source_type_id = ?,
            f_source_instance_id = ?,
            f_target_type_id = ?,
            f_target_instance_id = ?,
            f_properties = ?,
            f_valid_from = ?,
            f_valid_to = ?,
            f_manual_edited = 1,
            f_source_snapshot = ?
      WHERE f_id = ? AND f_network_id = ?`,
    [
      next.relationTypeId,
      next.sourceTypeId,
      next.sourceInstanceId,
      next.targetTypeId,
      next.targetInstanceId,
      next.properties ? JSON.stringify(next.properties) : null,
      toMysqlDateTime(next.validFrom),
      toMysqlDateTime(next.validTo),
      JSON.stringify(next.sourceValues),
      id,
      networkId,
    ],
  );
  return getInstanceRelation(networkId, id);
}

export async function restoreInstanceRelation(
  networkId: string,
  id: string,
): Promise<InstanceRelation | null> {
  if (!instanceRelationsEnabled()) return null;
  const current = await getInstanceRelation(networkId, id);
  if (!current) return null;
  const next = restoreRelationValues(current);
  const conn = await getPool();
  await conn.query(
    `UPDATE ${TABLE}
        SET f_relation_type_id = ?,
            f_source_type_id = ?,
            f_source_instance_id = ?,
            f_target_type_id = ?,
            f_target_instance_id = ?,
            f_properties = ?,
            f_valid_from = ?,
            f_valid_to = ?,
            f_manual_edited = 0,
            f_source_snapshot = NULL
      WHERE f_id = ? AND f_network_id = ?`,
    [
      next.relationTypeId,
      next.sourceTypeId,
      next.sourceInstanceId,
      next.targetTypeId,
      next.targetInstanceId,
      next.properties ? JSON.stringify(next.properties) : null,
      toMysqlDateTime(next.validFrom),
      toMysqlDateTime(next.validTo),
      id,
      networkId,
    ],
  );
  return getInstanceRelation(networkId, id);
}
