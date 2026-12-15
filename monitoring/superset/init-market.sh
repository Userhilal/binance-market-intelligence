#!/usr/bin/env bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -v reader_password="$MARKET_READER_PASSWORD" <<'SQL'
CREATE SCHEMA market;
CREATE ROLE market_reader LOGIN PASSWORD :'reader_password';
CREATE TABLE market.observations (
  event_utc timestamptz NOT NULL, symbol text NOT NULL CHECK(symbol IN ('BTCUSDT','ETHUSDT')),
  data_origin text NOT NULL, measure text NOT NULL, value double precision NOT NULL,
  target_kind text NOT NULL, export_utc timestamptz NOT NULL,
  PRIMARY KEY(event_utc,symbol,data_origin,measure,target_kind)
);
GRANT CONNECT ON DATABASE binance TO market_reader;
GRANT USAGE ON SCHEMA market TO market_reader;
GRANT SELECT ON market.observations TO market_reader;
SQL
