/**
 * 实例关系持久化（M4）：人工维护/文件导入的实例级关系，独立于对象属性存在。
 * 存储：openbkn 库 t_instance_relation；未配置 COPILOT_MYSQL_URL 时自动禁用。
 */
import { createPool, type Pool, type RowDataPacket } from "mysql2/promise";

export type InstanceRelation = {
  id: string;
  networkId: string;
  relationTypeId: string;
  sourceTypeId: string;
  sourceInstanceId: string;
  targetTypeId: string;
  targetInstanceId: string;
  properties?: Record<string, unknown>;
  validFrom?: string | null;
  validTo?: string | null;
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
  return rows.map((row) => ({
    id: String(row.f_id),
    networkId: String(row.f_network_id),
    relationTypeId: String(row.f_relation_type_id),
    sourceTypeId: String(row.f_source_type_id),
    sourceInstanceId: String(row.f_source_instance_id),
    targetTypeId: String(row.f_target_type_id),
    targetInstanceId: String(row.f_target_instance_id),
    properties:
      row.f_properties == null
        ? undefined
        : typeof row.f_properties === "string"
          ? JSON.parse(String(row.f_properties))
          : (row.f_properties as Record<string, unknown>),
    validFrom: row.f_valid_from ? new Date(row.f_valid_from).toISOString() : null,
    validTo: row.f_valid_to ? new Date(row.f_valid_to).toISOString() : null,
    createdAt: row.f_created_at ? new Date(row.f_created_at).toISOString() : undefined,
  }));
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
      `INSERT INTO ${TABLE} (f_id, f_network_id, f_relation_type_id, f_source_type_id, f_source_instance_id, f_target_type_id, f_target_instance_id, f_properties, f_valid_from, f_valid_to)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE f_properties = VALUES(f_properties), f_valid_from = VALUES(f_valid_from), f_valid_to = VALUES(f_valid_to)`,
      [
        newId(),
        networkId,
        item.relationTypeId,
        item.sourceTypeId,
        item.sourceInstanceId,
        item.targetTypeId,
        item.targetInstanceId,
        item.properties ? JSON.stringify(item.properties) : null,
        item.validFrom || null,
        item.validTo || null,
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
  properties: Record<string, unknown>,
): Promise<boolean> {
  if (!instanceRelationsEnabled()) return false;
  const conn = await getPool();
  const [result] = await conn.query(
    `UPDATE ${TABLE} SET f_properties = ? WHERE f_id = ? AND f_network_id = ?`,
    [JSON.stringify(properties ?? {}), id, networkId],
  );
  return Number((result as { affectedRows?: number }).affectedRows ?? 0) > 0;
}
