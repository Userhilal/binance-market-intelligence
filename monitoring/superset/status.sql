\set ON_ERROR_STOP on
SET client_min_messages = warning;
BEGIN;
SET LOCAL TIME ZONE 'UTC';
CREATE TABLE IF NOT EXISTS market.live_facts (
  symbol text PRIMARY KEY, measured_at timestamptz NOT NULL, collection text NOT NULL,
  websocket text, context text, published_at timestamptz, candle_open timestamptz, score_open timestamptz,
  forecast_decision timestamptz, forecast_recorded timestamptz, forecast_due timestamptz);
-- Ages and states are computed at display time: a dead collector cannot keep looking alive.
-- Superset rejects raw columns whose names are not plain identifiers.
DROP VIEW IF EXISTS market.live_status;
CREATE VIEW market.live_status AS
WITH facts AS (
  SELECT *, now() - (candle_open + interval '1 minute') AS candle_age,
    CASE WHEN collection = 'failed' THEN 'EN ÉCHEC' WHEN collection = 'interrupted' THEN 'INTERROMPUE'
         WHEN collection <> 'running' THEN 'ARRÊTÉE'
         WHEN now() - measured_at > interval '3 minutes' THEN 'SANS SIGNAL'
         WHEN candle_open IS NULL OR now() - candle_open > interval '6 minutes' THEN 'EN RETARD'
         ELSE 'ACTUELLE' END AS state
  FROM market.live_facts)
SELECT
  CASE state WHEN 'ACTUELLE' THEN '🟢 ACTUELLE' WHEN 'EN RETARD' THEN '🟠 EN RETARD'
       WHEN 'EN ÉCHEC' THEN '🔴 EN ÉCHEC' ELSE '⚪ ' || state END AS "État",
  left(symbol, 3) || ' / USDT' AS "Marché",
  to_char((candle_open + interval '1 minute') AT TIME ZONE 'UTC', 'DD/MM HH24:MI') AS "Dernière_bougie_UTC",
  round(extract(epoch FROM candle_age) / 60.0, 1) AS "Âge_min",
  to_char(published_at AT TIME ZONE 'UTC', 'DD/MM HH24:MI:SS') AS "Publication_UTC",
  CASE WHEN forecast_due > now() THEN 'Valide jusqu’à ' || to_char(forecast_due AT TIME ZONE 'UTC', 'HH24:MI')
            || ' · préavis réel ' || round(extract(epoch FROM forecast_due - forecast_recorded)) || ' s'
       ELSE 'Aucune prévision actuellement valide · ' || CASE
         WHEN state NOT IN ('ACTUELLE', 'EN RETARD') THEN 'collecte non active'
         WHEN candle_open IS NULL THEN 'aucune bougie live'
         WHEN score_open IS DISTINCT FROM candle_open THEN 'contexte de 61 min incomplet'
         WHEN forecast_due IS NOT NULL THEN 'dernière expirée à ' || to_char(forecast_due AT TIME ZONE 'UTC', 'HH24:MI') || ', suivante attendue'
         ELSE 'bougies traitées après l’échéance' END END AS "Prévision_5_min",
  'WebSocket ' || CASE websocket WHEN 'connected' THEN 'connecté' WHEN 'reconnecting' THEN 'en reconnexion'
       WHEN 'connecting' THEN 'en connexion' ELSE 'inconnu' END
  || ' · REST ' || CASE context WHEN 'current' THEN 'à jour' WHEN 'degraded' THEN 'dégradé'
       WHEN 'unavailable' THEN 'indisponible' ELSE 'inconnu' END AS "Sources",
  to_char(now() AT TIME ZONE 'UTC', 'HH24:MI:SS') AS "Vérifié_à_UTC"
FROM facts ORDER BY symbol;
GRANT SELECT ON market.live_status TO market_reader;
DELETE FROM market.live_facts;
\copy market.live_facts FROM '/market-output/status.csv' WITH (FORMAT csv)
COMMIT;
