-- Copyright openbkn.ai
-- Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt.
--
-- Dataset display names are normalized by the service (NFKC, whitespace
-- folding, and case folding). The database enforces the resulting key so
-- concurrent requests cannot both create the same logical dataset name.
-- Rows containing NULL remain readable until startup backfills them.

ALTER TABLE datasets
    ADD COLUMN IF NOT EXISTS name_normalized VARCHAR(160) NULL;

CREATE UNIQUE INDEX IF NOT EXISTS ux_datasets_name_normalized
    ON datasets (name_normalized);
