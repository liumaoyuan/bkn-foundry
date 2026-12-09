-- Copyright 2026 openbkn.ai
--
-- Licensed under the Apache License, Version 2.0.
-- See the LICENSE file in the project root for details.

USE openbkn;

-- Rules conclude as enum values now; alert generation was removed from the engine.
DROP TABLE IF EXISTS t_rule_alert;
