-- Idempotent schema migration: why an unresolved group has no culprit.
--
-- MUST run before step 07 names the column in its INSERT list. NULL on resolved
-- rows, and on every partition written before as_contribution attribution.
-- Appended last, matching step 07's final SELECT column and the fresh-table DDL.
ALTER TABLE `mlab-collaboration.${DS}.events_explained_daily`
  ADD COLUMN IF NOT EXISTS unattributed_reason STRING;
