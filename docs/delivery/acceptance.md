# Acceptance criteria: Binance phases 6–9
This checklist is not a result report. Use only official historical Binance data or actual public live messages. Mark historical replay as replay, and mark missing output unavailable rather than filling it with invented values.

## 6 — Acquisition and streaming
- Spot WebSocket receives and normalizes real BTCUSDT and ETHUSDT trade events.
- Kafka and the three Structured Streaming queries write to separate Delta Bronze, Silver, and Gold layers. Document restart and replay behavior.
- Checkpoint directories must not be deleted during routine restarts. Bronze may retain raw duplicates; Silver keys (symbol, trade_id) and Gold keys (symbol, minute UTC) must be unique.
- The historical anomaly detectors load the exact Phase 5 vector and calibrated thresholds, including the signed-log transformation of return Z-score 60m. Anomaly detection is not a forecast.

## 7 — Historical and real-time convergence
- Verify reconstructed real-trade candles against Binance's published one-minute candles over an overlapping interval. Compare OHLC, base/quote volume, trade count and taker-buy ratio with declared precision.
- Use a canonical one-minute contract with UTC, source lineage and unique keys. Define deterministic precedence for overlapping sources without overwriting real observations with an estimate. Preserve data gaps rather than generating market candles.
- Validate numerical feature parity on contiguous periods and measure input discrepancies; keep historical and live timestamps distinguishable.

## 8 — Forward five-minute volatility
- Prediction clock: after minute t closes. The realized target is the square root of the sum of squared returns for minutes t+1 through t+5; labels require all five real observations at consecutive minute timestamps.
- Define a high-volatility threshold using training labels only; keep per-symbol threshold and data/time provenance.
- Chronological train, validation, and held-out test with label windows purged across split cuts. No future inputs at prediction time. Fit Spark MLlib RandomForestClassifier and compare against a simple recent-volatility baseline on the same held-out period. Report positive prevalence, PR-AUC, ROC-AUC, thresholded precision/recall and sample counts, whether or not the model improves the baseline.
- Keep anomaly flags and future-volatility predictions separate. Join each historical prediction to actual outcomes only after its target interval is complete.

## 9 — Monitoring and delivery
- Dashboard reads only stored observations and real outputs, with UTC timestamps, historical/replay/live provenance, and freshness. Empty or delayed results remain visibly unavailable.
- Separate market observations, anomaly alerts, forecast probability and realized outcomes. Show data quality or lag where available.
- Provide reproducible launch commands, checks, architecture, limitations and demo evidence. No claims of a component passing without recorded output.
