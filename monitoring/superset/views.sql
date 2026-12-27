\set ON_ERROR_STOP on
SET client_min_messages = warning;
BEGIN;
SET LOCAL TIME ZONE 'UTC';
-- Presentation only: every figure below is read from market.observations, market.alerts
-- and market.live_facts, which hold the published Delta results.
CREATE TABLE IF NOT EXISTS market.alerts (
  event_utc timestamptz NOT NULL, symbol text NOT NULL, close double precision NOT NULL,
  sources text NOT NULL, severity text NOT NULL, iforest_score double precision, kmeans_score double precision,
  PRIMARY KEY (event_utc, symbol));

-- French number format, independent from the server locale.
CREATE OR REPLACE FUNCTION market.fr(value double precision, decimals int) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT translate(to_char(value::numeric, 'FM999,999,999,990' || CASE WHEN decimals > 0 THEN '.' || repeat('0', decimals) ELSE '' END),
                   ',.', U&'\202F,') $$;

-- One candle per minute: the one rebuilt from live trades, else the official REST candle.
CREATE OR REPLACE VIEW market.candles AS
SELECT DISTINCT ON (symbol, event_utc) event_utc, symbol, data_origin, open, high, low, close, volume, trades
FROM (SELECT event_utc, symbol, data_origin,
        max(value) FILTER (WHERE measure = 'open_usdt') AS open, max(value) FILTER (WHERE measure = 'high_usdt') AS high,
        max(value) FILTER (WHERE measure = 'low_usdt') AS low, max(value) FILTER (WHERE measure = 'close_usdt') AS close,
        max(value) FILTER (WHERE measure = 'base_volume') AS volume, max(value) FILTER (WHERE measure = 'trade_count') AS trades
      FROM market.observations WHERE data_origin IN ('live_stream', 'exchange_backfill') GROUP BY 1, 2, 3) p
WHERE open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL AND close IS NOT NULL
ORDER BY symbol, event_utc, (data_origin = 'live_stream') DESC;

CREATE OR REPLACE VIEW market.recent_alerts AS
SELECT event_utc, symbol, left(symbol, 3) || ' / USDT' AS "Marché", close AS "Clôture",
  replace(replace(replace(replace(sources, 'ISOLATION_FOREST', 'Isolation Forest'), 'KMEANS', 'MiniBatch K-Means'),
    'RULE', 'Règle Z-score'), ' | ', ' + ') AS "Détecteurs",
  CASE severity WHEN 'CRITICAL' THEN 'Critique' WHEN 'HIGH' THEN 'Élevée' WHEN 'MEDIUM' THEN 'Moyenne'
    WHEN 'LOW' THEN 'Faible' ELSE severity END AS "Sévérité",
  iforest_score AS "Score_Isolation_Forest", kmeans_score AS "Score_KMeans"
FROM market.alerts;

-- Summary cards: last known values with their time, never a default value.
-- One HTML cell, shown by a standard Superset table, which filters it like any other text.
DROP VIEW IF EXISTS market.summary_cards;
CREATE VIEW market.summary_cards AS
WITH last AS (SELECT DISTINCT ON (symbol) * FROM market.candles ORDER BY symbol, event_utc DESC),
risk AS (SELECT DISTINCT ON (o.symbol) o.symbol, o.event_utc, o.value, t.value AS threshold
  FROM market.observations o LEFT JOIN market.observations t ON t.symbol = o.symbol AND t.event_utc = o.event_utc
    AND t.data_origin = o.data_origin AND t.measure = 'risk_threshold'
  WHERE o.measure = 'probability_5m_issued' AND o.data_origin = 'live_stream' ORDER BY o.symbol, o.event_utc DESC),
score AS (SELECT DISTINCT ON (symbol) symbol, event_utc, value FROM market.observations
  WHERE measure = 'anomaly' AND data_origin = 'live_stream' ORDER BY symbol, event_utc DESC),
wanted AS (SELECT unnest(ARRAY['BTCUSDT', 'ETHUSDT']) AS symbol),
cards AS (SELECT w.symbol, left(w.symbol, 3) AS code, CASE w.symbol WHEN 'BTCUSDT' THEN 'Bitcoin' ELSE 'Ethereum' END AS name,
  coalesce(market.fr(l.close, 2), '–') AS price,
  to_char((l.event_utc + interval '1 minute') AT TIME ZONE 'UTC', 'HH24:MI') AS closed_at,
  coalesce((SELECT CASE WHEN l.close >= b.close THEN '▲ +' ELSE '▼ −' END || market.fr(abs(l.close / b.close - 1) * 100, 2) || ' % en 1 h'
     FROM market.candles b WHERE b.symbol = l.symbol AND b.event_utc = l.event_utc - interval '1 hour'), 'Variation sur 1 h indisponible') AS change_1h,
  coalesce((SELECT CASE WHEN l.close >= b.close THEN 'up' ELSE 'down' END
     FROM market.candles b WHERE b.symbol = l.symbol AND b.event_utc = l.event_utc - interval '1 hour'), 'none') AS trend,
  coalesce(market.fr(l.volume, 2), '–') AS volume, coalesce(market.fr(l.trades, 0), '–') AS trades,
  CASE WHEN s.symbol IS NULL THEN 'Non analysée' WHEN s.event_utc < now() - interval '15 minutes' THEN 'Analyse en attente' WHEN s.value = 1 THEN 'Anomalie signalée' ELSE 'Aucune anomalie' END AS anomaly,
  CASE WHEN s.symbol IS NULL OR s.event_utc < now() - interval '15 minutes' THEN 'none' WHEN s.value = 1 THEN 'alert' ELSE 'ok' END AS anomaly_state,
  to_char((s.event_utc + interval '1 minute') AT TIME ZONE 'UTC', 'HH24:MI') AS analysed_at,
  (SELECT count(*) FROM market.alerts a WHERE a.symbol = w.symbol AND a.event_utc > now() - interval '1 hour') AS alerts_1h,
  CASE WHEN r.event_utc + interval '5 minutes' > now() THEN market.fr(r.value * 100, 1) || ' %' ELSE 'Aucune valide' END AS risk,
  CASE WHEN r.event_utc + interval '5 minutes' <= now() OR r.symbol IS NULL THEN 'none'
       WHEN r.value >= r.threshold THEN 'alert' ELSE 'ok' END AS risk_state,
  CASE WHEN r.symbol IS NULL THEN 'pas encore de prévision'
       WHEN r.event_utc + interval '5 minutes' > now() THEN 'jusqu’à ' || to_char((r.event_utc + interval '5 minutes') AT TIME ZONE 'UTC', 'HH24:MI')
       ELSE 'dernière : ' || market.fr(r.value * 100, 1) || ' % à ' || to_char(r.event_utc AT TIME ZONE 'UTC', 'HH24:MI') END AS risk_when,
  coalesce(market.fr(r.threshold * 100, 1) || ' %', '–') AS risk_threshold
FROM wanted w LEFT JOIN last l USING (symbol) LEFT JOIN score s USING (symbol) LEFT JOIN risk r USING (symbol))
SELECT '<div class="bmi-cards">' || string_agg('<div class="bmi-card bmi-' || code || '"><div class="bmi-head"><span class="bmi-name">' || name
  || '</span><span class="bmi-pair">' || code || ' / USDT</span></div><div class="bmi-price">' || price || ' <span class="bmi-unit">USDT</span></div>'
  || '<div class="bmi-line"><span class="bmi-' || trend || '">' || change_1h || '</span> · clôture de ' || coalesce(closed_at, '–') || ' UTC</div>'
  || '<div class="bmi-grid"><div><div class="bmi-label">Risque ≥ 1 % à 5 min</div><div class="bmi-value bmi-' || risk_state || '">' || risk
  || '</div><div class="bmi-note">' || risk_when || '<br>seuil ' || risk_threshold || '</div></div><div><div class="bmi-label">Détection</div><div class="bmi-value bmi-'
  || anomaly_state || '">' || anomaly || '</div><div class="bmi-note">minute de ' || coalesce(analysed_at, '–') || '<br>' || alerts_1h || CASE WHEN alerts_1h > 1 THEN ' alertes' ELSE ' alerte' END
  || ' en 1 h</div></div><div><div class="bmi-label">Dernière minute</div><div class="bmi-value">' || volume || ' ' || code || '</div><div class="bmi-note">' || trades
  || '<br>transactions</div></div></div></div>', '' ORDER BY symbol) || '</div>' AS "Synthèse"
FROM cards;

-- Superset 4.1 has no candlestick chart: the last 60 minutes are drawn here as an SVG image,
-- under 60 transparent zones that carry the exact values of each minute (shown on hover).
-- Hollow = rise, filled = fall, so that colour is never the only clue. A missing minute stays empty.
DROP VIEW IF EXISTS market.candle_chart;
CREATE VIEW market.candle_chart AS
WITH frame AS (SELECT symbol, max(event_utc) AS last FROM market.candles GROUP BY symbol),
w AS (SELECT c.*, 59 - (extract(epoch FROM f.last - c.event_utc) / 60)::int AS slot
  FROM market.candles c JOIN frame f USING (symbol) WHERE c.event_utc > f.last - interval '60 minutes'),
scale AS (SELECT symbol, min(low) AS lo, greatest(max(high) - min(low), 1e-9) AS span, greatest(max(volume), 1e-9) AS vmax FROM w GROUP BY symbol),
g AS (SELECT w.*, round((14 + slot * 15.2)::numeric, 1) AS x,
    round((16 + (lo + span - high) / span * 236)::numeric, 1) AS yh, round((16 + (lo + span - low) / span * 236)::numeric, 1) AS yl,
    round((16 + (lo + span - greatest(open, close)) / span * 236)::numeric, 1) AS yt,
    round((16 + (lo + span - least(open, close)) / span * 236)::numeric, 1) AS yb,
    round((volume / vmax * 64)::numeric, 1) AS vh, close >= open AS up,
    EXISTS (SELECT 1 FROM market.alerts a WHERE a.symbol = w.symbol AND a.event_utc = w.event_utc) AS alert
  FROM w JOIN scale USING (symbol)),
candle AS (SELECT symbol, string_agg(
    '<g opacity="' || CASE WHEN data_origin = 'live_stream' THEN '1' ELSE '0.45' END || '">'
    || '<line x1="' || x + 7.5 || '" x2="' || x + 7.5 || '" y1="' || yh || '" y2="' || yt || '" stroke="' || colour || '" stroke-width="1.6"></line>'
    || '<line x1="' || x + 7.5 || '" x2="' || x + 7.5 || '" y1="' || yb || '" y2="' || yl || '" stroke="' || colour || '" stroke-width="1.6"></line>'
    || '<rect x="' || x + 2.5 || '" y="' || yt || '" width="10" height="' || greatest(yb - yt, 1.2) || '" fill="' || CASE WHEN up THEN '#ffffff' ELSE colour END
    || '" stroke="' || colour || '" stroke-width="1.6"></rect>'
    || '<rect x="' || x + 2.5 || '" y="' || 330 - vh || '" width="10" height="' || vh || '" fill="' || colour || '" opacity="0.45"></rect>'
    || CASE WHEN alert THEN '<path d="M' || x + 7.5 || ' ' || greatest(yh - 3, 11) || 'l-6 -10h12z" fill="#B45309"></path>' ELSE '' END || '</g>',
    '' ORDER BY slot) AS body
  FROM (SELECT g.*, CASE WHEN up THEN '#0F8A6D' ELSE '#D1435B' END AS colour FROM g) c GROUP BY symbol),
hover AS (SELECT f.symbol, string_agg('<span class="bmi-hit"' || CASE WHEN g.slot IS NULL THEN ' title="Minute non reçue"' ELSE ' title="'
    || to_char(event_utc AT TIME ZONE 'UTC', 'DD/MM HH24:MI') || ' UTC · ouverture ' || market.fr(open, 2) || ' · haut ' || market.fr(high, 2)
    || ' · bas ' || market.fr(low, 2) || ' · clôture ' || market.fr(close, 2) || ' · volume ' || market.fr(volume, 3) || ' · ' || market.fr(trades, 0) || ' transactions'
    || CASE WHEN data_origin = 'live_stream' THEN '' ELSE ' · bougie officielle REST' END || CASE WHEN alert THEN ' · ANOMALIE SIGNALÉE' ELSE '' END || '"' END
    || '></span>', '' ORDER BY n) AS body
  FROM frame f CROSS JOIN generate_series(0, 59) n LEFT JOIN g ON g.symbol = f.symbol AND g.slot = n GROUP BY f.symbol),
grid AS (SELECT symbol, string_agg('<line x1="14" x2="926" y1="' || 16 + i * 59 || '" y2="' || 16 + i * 59 || '" stroke="#E5E7EB" stroke-width="1"></line>'
    || '<text x="934" y="' || 20 + i * 59 || '" font-size="12" fill="#4B5563">' || market.fr(lo + span * (4 - i) / 4.0, 2) || '</text>', '' ORDER BY i) AS body
  FROM scale, generate_series(0, 4) i GROUP BY symbol),
hours AS (SELECT symbol, string_agg('<text x="' || x + 7.5 || '" y="350" font-size="12" text-anchor="middle" fill="#4B5563">'
    || to_char(event_utc AT TIME ZONE 'UTC', 'HH24:MI') || '</text>', '' ORDER BY slot) AS body
  FROM g WHERE extract(minute FROM event_utc)::int % 10 = 0 GROUP BY symbol)
SELECT f.symbol, '<div class="bmi-candles"><div class="bmi-note">' || left(f.symbol, 3) || ' / USDT · '
  || (SELECT count(*) FROM g WHERE g.symbol = f.symbol) || ' minutes sur 60, dont '
  || (SELECT count(*) FROM g WHERE g.symbol = f.symbol AND data_origin <> 'live_stream') || ' complétées par REST (teinte claire) · dernière clôture '
  || to_char((f.last + interval '1 minute') AT TIME ZONE 'UTC', 'DD/MM HH24:MI') || ' UTC · bougie creuse : hausse, pleine : baisse · triangle : anomalie signalée</div>'
  || '<div class="bmi-plot"><img class="bmi-svg" alt="Chandeliers des 60 dernières minutes" src="data:image/svg+xml;base64,' || translate(encode(convert_to(
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1010 358" font-family="Segoe UI, Arial, sans-serif">' || grid.body
  || '<text x="934" y="280" font-size="12" fill="#4B5563">Volume</text><line x1="14" x2="926" y1="330" y2="330" stroke="#9CA3AF" stroke-width="1"></line>'
  || candle.body || coalesce(hours.body, '') || '</svg>', 'UTF8'), 'base64'), E'\n', '') || '"><div class="bmi-hits">' || hover.body || '</div></div></div>' AS "Chandeliers"
FROM frame f JOIN candle USING (symbol) JOIN hover USING (symbol) JOIN grid USING (symbol) LEFT JOIN hours USING (symbol);

GRANT EXECUTE ON FUNCTION market.fr(double precision, int) TO market_reader;
GRANT SELECT ON market.candles, market.alerts, market.recent_alerts, market.summary_cards, market.candle_chart TO market_reader;
COMMIT;
