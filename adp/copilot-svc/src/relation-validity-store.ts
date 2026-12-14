import { createPool, type Pool, type RowDataPacket } from "mysql2/promise";

import type {
  RelationValidityInput,
  StoredRelationValidity,
} from "./relation-validity.js";

const TABLE = "t_relation_validity_mapping";
let pool: Pool | null = null;
let ready = false;

function enabled(): boolean {
  return Boolean(process.env.COPILOT_MYSQL_URL);
}

async function getPool(): Promise<Pool> {
  if (!pool) {
    pool = createPool({
      uri: process.env.COPILOT_MYSQL_URL,
      connectionLimit: 2,
      connectTimeout: 8000,
    });
  }
  if (!ready) {
    await pool.query(`CREATE TABLE IF NOT EXISTS ${TABLE} (
      f_network_id varchar(64) NOT NULL,
      f_relation_type_id varchar(64) NOT NULL,
      f_valid_from_property varchar(255) NOT NULL DEFAULT '',
      f_valid_to_property varchar(255) NOT NULL DEFAULT '',
      f_updated_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (f_network_id, f_relation_type_id)
    )`);
    ready = true;
  }
  return pool;
}

export async function listStoredRelationValidity(
  networkId: string,
): Promise<StoredRelationValidity[]> {
  if (!enabled()) return [];
  const conn = await getPool();
  const [rows] = await conn.query<RowDataPacket[]>(
    `SELECT f_relation_type_id, f_valid_from_property, f_valid_to_property
       FROM ${TABLE}
      WHERE f_network_id = ?
      ORDER BY f_relation_type_id`,
    [networkId],
  );
  return rows.map((row) => ({
    relationTypeId: String(row.f_relation_type_id),
    validFromProperty: String(row.f_valid_from_property ?? ""),
    validToProperty: String(row.f_valid_to_property ?? ""),
  }));
}

export async function saveStoredRelationValidity(
  networkId: string,
  relationTypeId: string,
  input: RelationValidityInput,
): Promise<void> {
  if (!enabled()) return;
  const conn = await getPool();
  const validFromProperty = String(input.validFromProperty ?? "").trim();
  const validToProperty = String(input.validToProperty ?? "").trim();
  if (!validFromProperty && !validToProperty) {
    await conn.query(
      `DELETE FROM ${TABLE} WHERE f_network_id = ? AND f_relation_type_id = ?`,
      [networkId, relationTypeId],
    );
    return;
  }
  await conn.query(
    `INSERT INTO ${TABLE}
       (f_network_id, f_relation_type_id, f_valid_from_property, f_valid_to_property)
     VALUES (?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE
       f_valid_from_property = VALUES(f_valid_from_property),
       f_valid_to_property = VALUES(f_valid_to_property)`,
    [networkId, relationTypeId, validFromProperty, validToProperty],
  );
}
