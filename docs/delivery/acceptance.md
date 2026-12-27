# Acceptance criteria: Binance phases 6–9
This checklist is not a result report. Use only official historical Binance data or actual public live messages. Mark historical replay as replay, and mark missing output unavailable rather than filling it with invented values.

## 6 — Acquisition and streaming
- Spot WebSocket receives and normalizes real BTCUSDT and ETHUSDT trade events.
- Kafka and the three Structured Streaming queries write to separate Delta Bronze, Silver, and Gold layers. Document restart and replay behavior.
- Checkpoint directories must not be deleted during routine restarts. Bronze may retain raw duplicates; Silver keys (symbol, trade_id) and Gold keys (symbol, minute UTC) must be unique.
- The anomaly detectors load the exact Phase 5 vector of 21 shared variables and calibrated thresholds, including the signed-log transformation of the Z-scores. Anomaly detection is not a forecast.

## 7 — Historical and real-time convergence
- Verify reconstructed real-trade candles against Binance's published one-minute candles over an overlapping interval. Compare OHLC, base/quote volume, trade count and taker-buy ratio with declared precision.
- Use a canonical one-minute contract with UTC, source lineage and unique keys. Define deterministic precedence for overlapping sources without overwriting real observations with an estimate. Preserve data gaps rather than generating market candles.
- Validate numerical feature parity on contiguous periods and measure input discrepancies; keep historical and live timestamps distinguishable.

## 8 — Five-minute price-movement classification (approved delivery target)
- Delivery target approved by Asmaa: `return-1pct`, `y = 1` iff `abs(close[t+5 min] / close[t] - 1) >= 0.01`, otherwise 0. Apply separately to BTCUSDT and ETHUSDT. The 1% business threshold is fixed; do not replace it by a train percentile.
- Inputs are the same 21 variables as the anomaly detectors, from one contract used by batch and streaming. The two model branches stay independent: neither reads the output of the other.
- Predict after candle t has closed, using only information available then. Five real consecutive minute intervals and a fully closed future endpoint are required for labels; do not fill gaps or use future values as inputs.
- Chronological train, validation and independent test, with all label horizons purged at split boundaries. Fit preprocessing on train and tune on validation only. Verify feature order, model UID, real PipelineModel loading and held-out predictions after reload.
- Use Spark MLlib RandomForestClassifier and compare to the recent-volatility baseline on the same holdout. Report positive counts, prevalence, PR-AUC, ROC-AUC and thresholded precision/recall, including poor results. No silent change of the target when positives are rare.
- Persist genuine forecasts before their deadlines; match outcomes only after their complete future interval is observed. Keep anomaly flags separate from predictions and actual outcomes, with source lineage and model identity.
- The previous `realized-p90` definition (future realized volatility above the per-symbol train p90) is a separate archived experiment. Preserve its reports/artifacts; it is not the approved delivery label. See the dated [target decision](../validation_windows/20261219T201814Z/TARGET_DECISION.md).

## 9 — Monitoring and delivery
- Follow score distributions, drift (PSI against training) and realized performance; show no rate before 100 observations.
- Dashboard reads only stored observations and real outputs, with UTC timestamps, historical/replay/live provenance, and freshness. Empty or delayed results remain visibly unavailable.
- Separate market observations, anomaly alerts, forecast probability and realized outcomes. Show data quality or lag where available.
- Provide reproducible launch commands, checks, architecture, limitations and demo evidence. No claims of a component passing without recorded output.
