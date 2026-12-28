-- Copyright openbkn.ai
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.
USE openbkn;

CREATE TABLE IF NOT EXISTS t_bkn_storage_default (
  f_id TINYINT NOT NULL PRIMARY KEY,
  f_catalog VARCHAR(128) NOT NULL,
  f_schema VARCHAR(128) NOT NULL,
  f_updater VARCHAR(64) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS t_bkn_storage_network (
  f_kn VARCHAR(40) NOT NULL,
  f_branch VARCHAR(40) NOT NULL,
  f_created BIGINT NOT NULL,
  f_generation CHAR(36) NOT NULL PRIMARY KEY,
  f_catalog VARCHAR(128) NOT NULL,
  f_schema VARCHAR(128) NOT NULL,
  UNIQUE KEY uk_storage_network(f_kn,f_branch,f_created)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- Reserved resources are never offered to a different import or a recreated network.
CREATE TABLE IF NOT EXISTS t_bkn_storage_item (
  f_request CHAR(36) NOT NULL,
  f_kind VARCHAR(12) NOT NULL,
  f_model VARCHAR(40) NOT NULL,
  f_generation CHAR(36) NOT NULL,
  f_kn VARCHAR(40) NOT NULL,
  f_branch VARCHAR(40) NOT NULL,
  f_actor VARCHAR(64) NOT NULL,
  f_actor_type VARCHAR(32) NOT NULL,
  f_plan CHAR(64) NOT NULL,
  f_resource VARCHAR(128) DEFAULT NULL,
  f_task VARCHAR(128) NOT NULL DEFAULT '',
  f_state VARCHAR(24) NOT NULL,
  f_reason VARCHAR(40) NOT NULL DEFAULT '',
  f_attempts INT NOT NULL DEFAULT 0,
  f_next BIGINT NOT NULL DEFAULT 0,
  f_changed TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (f_request,f_kind,f_model),
  UNIQUE KEY uk_storage_resource(f_resource),
  KEY idx_storage_generation(f_generation),
  KEY idx_storage_queue(f_state,f_next)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
