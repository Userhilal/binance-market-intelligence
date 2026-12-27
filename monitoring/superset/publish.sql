\set ON_ERROR_STOP on
BEGIN;
SET LOCAL client_min_messages = warning;
SET LOCAL TIME ZONE 'UTC';
-- Atomic snapshot replacement: if parsing or validation fails, rollback leaves the previous actual data intact.
TRUNCATE market.observations;
\copy market.observations(event_utc,symbol,data_origin,measure,value,target_kind,export_utc) FROM '/market-output/market.csv' WITH (FORMAT csv, HEADER true, FORCE_NOT_NULL (target_kind))
CREATE TABLE IF NOT EXISTS market.alerts (
  event_utc timestamptz NOT NULL, symbol text NOT NULL, close double precision NOT NULL,
  sources text NOT NULL, severity text NOT NULL, iforest_score double precision, kmeans_score double precision,
  PRIMARY KEY (event_utc, symbol));
TRUNCATE market.alerts;
\copy market.alerts FROM '/market-output/alerts.csv' WITH (FORMAT csv, HEADER true)
COMMIT;
SELECT count(*) AS real_snapshot_rows FROM market.observations;
