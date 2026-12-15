\set ON_ERROR_STOP on
BEGIN;
SET LOCAL TIME ZONE 'UTC';
-- Atomic snapshot replacement: if parsing or validation fails, rollback leaves the previous actual data intact.
TRUNCATE market.observations;
\copy market.observations(event_utc,symbol,data_origin,measure,value,target_kind,export_utc) FROM '/market-output/market.csv' WITH (FORMAT csv, HEADER true, FORCE_NOT_NULL (target_kind))
COMMIT;
SELECT count(*) AS real_snapshot_rows FROM market.observations;
