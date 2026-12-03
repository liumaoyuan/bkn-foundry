-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- Rules are now tested (dry-run) instead of executed; a test persists nothing.
-- Dropping this table is irreversible. Back it up before upgrading when historical
-- execution records must be retained.
DROP TABLE IF EXISTS t_rule_execution;
