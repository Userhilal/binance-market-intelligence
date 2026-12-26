# Phase 6 — Complete real-time streaming pipeline

This update extends the existing Phase 6 Bronze ingestion into a complete live path:

```text
Binance Spot WebSocket (real BTCUSDT / ETHUSDT trades)
        -> Kafka: binance.trades.realtime.v1
        -> Delta Bronze (raw event + Kafka metadata + validation)
        -> Delta Silver (typed values, valid trades, idempotent trade-ID deduplication)
        -> 1-minute Gold candles (OHLC, base/quote volume, trade count, taker-buy ratio, VWAP)
        -> 21 shared variables, stored in the Gold features table
        -> branch 1: Isolation Forest + MiniBatch K-Means + Z-score rule -> scores, alerts, Kafka alert topic
        -> branch 2: Spark MLlib Random Forest -> ledger of +5 min risk predictions
```

No synthetic market events are generated. The WebSocket producer continues to use the public Binance Spot trade stream. The stream only loads trained models; `run_training.ps1` builds them.

## Important compatibility requirements

- Keep the existing `docker-compose.yml` unchanged.
- Keep `config/anomaly_detection.json` in the project root.
- Keep `models/volatility_risk/` (risk classifier and its report) and `models/monitoring_reference.json`.
- Keep the Phase 5 model files in `models/anomaly_detection/`:
  - `btcusdt_anomaly_models.joblib`
  - `ethusdt_anomaly_models.joblib`
- Keep the historical feature Delta table at `/home/jovyan/lakehouse/gold/market_features` if you want the optional rolling-context warm start.
- The Spark container must already have the Phase 5 ML dependencies (`numpy`, `scikit-learn==1.7.1`, `joblib`) installed, as in the Phase 5 environment.
- The project Docker Compose must have the `kafka` and `spark` services running.

## What the new jobs do

### Bronze

Consumes the existing Kafka topic and stores the raw JSON, Kafka topic/partition/offset, parsed trade fields, event timestamp, validity flag and parse status in the V3 Bronze path.

### Silver

Reads Bronze as a Delta stream, retains valid BTCUSDT/ETHUSDT trades, casts prices and quantities to `DECIMAL(38,18)`, derives the aggressor side, and uses an append-only, idempotent anti-join by `(symbol, trade_id)`. Replayed micro-batches therefore do not duplicate Silver trades, while Silver remains safe as a Delta streaming source for Gold. Invalid events remain auditable in Bronze and are also isolated in the Silver quarantine table. Bronze is a raw audit layer, so duplicate raw messages are retained there by design.

### Gold

Aggregates Silver trades into event-time one-minute candles using a two-minute watermark. Each candle includes OHLC, base/quote volume, trade count, taker-buy volume/ratio and VWAP. Gold candles are upserted by `(symbol, open_time)`.

### Live feature engineering and ML

The Gold job computes the 21 variables with the same function as the historical build, `machine_learning/features/market_features.py`, and stores them in `gold/binance_features_1m_v3`. It uses the existing symbol-specific Phase 5 model bundles and their calibrated thresholds. It also reproduces the transparent rolling-Z-score rule baseline. It writes scored rows and anomaly rows to Delta and publishes alert messages to `binance.anomalies.realtime.v1`.

The risk classifier reads the same 21 variables and no anomaly output. Each prediction is inserted once in `gold/binance_risk_predictions_v3`, with the time at which it was issued.

The alert union is an operational flag, not a probability or a supervised forecast. Severity is `HIGH` for a rule alert or agreement between both ML detectors, and `MEDIUM` for a single ML detector. The source detectors are preserved in `alert_sources`.

## Rolling-window warm-up — do not fake this

The 5/15/60-minute features require consecutive real one-minute observations. The job optionally merges the latest 120 historical candles into the Gold candle table only when the historical Delta source is recent (within 1 hour by default). A time gap between historical data and live data is detected; the rolling windows are not allowed to bridge that gap. If there is no recent contiguous history, the live stream must run long enough to accumulate at least 62 consecutive one-minute candles (60 prior returns plus the current return) per symbol before ML scores can be produced.

This is intentional: 100 or 200 captured trades validate ingestion, but they do not provide 60 minutes of valid rolling context. Do not create fake candles to force the ML stage to emit scores.

## Install the update

Extract this complete ZIP into:

`<dossier du projet>`

Merge the `streaming` directory with the existing one. Do not overwrite `.env`, `docker-compose.yml`, `config/anomaly_detection.json`, `models/`, or historical data.

## Run the complete Phase 6 pipeline

Open PowerShell Terminal 1 in the project root:

```powershell
.\.venv\Scripts\Activate.ps1
docker compose up -d kafka spark
.\streaming\scripts\check_phase6_environment.ps1
.\streaming\scripts\create_phase6_topics.ps1
python -m unittest discover -s .\streaming\tests -v
python -m py_compile .\streaming\spark\03_run_phase6_pipeline.py .\streaming\spark\04_verify_phase6_pipeline.py
.\streaming\scripts\run_phase6_pipeline.ps1 -StartingOffsets earliest
```

Keep Terminal 1 running. It hosts all three Spark streaming queries in one Spark application to avoid starting three separate Spark drivers inside the 4 GB Spark container.

Open PowerShell Terminal 2 in the same project root:

```powershell
.\.venv\Scripts\Activate.ps1
python .\streaming\producer\binance_trade_producer.py
```

This publishes real Binance trades continuously. Stop the producer with `Ctrl+C` first, then stop the Spark application with `Ctrl+C`.

## Verify the end-to-end result

After both symbols have sufficient real one-minute history:

```powershell
.\streaming\scripts\verify_phase6_pipeline.ps1
```

Expected final marker:

`PHASE6_BRONZE_SILVER_GOLD_ML_VERIFICATION_PASSED`

The verifier checks that Bronze, Silver, Gold candles and Gold ML scores exist; that both symbols are represented in scored data; and that trade/candle/score keys are unique. The alert table may legitimately contain zero rows if no anomaly threshold was crossed. The Kafka alert topic is also checked.

## V3 storage locations

- Bronze: `/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3`
- Silver: `/home/jovyan/lakehouse/silver/binance_trades_realtime_v3`
- Gold candles: `/home/jovyan/lakehouse/gold/binance_candles_1m_v3`
- Gold scores: `/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3`
- Gold alerts: `/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3`
- Kafka alert topic: `binance.anomalies.realtime.v1`

The complete pipeline now uses fresh V3 data paths and checkpoints because older versions could write Parquet without a Delta commit. Keep V2 data and checkpoints untouched. Use `-StartingOffsets earliest` to replay only Kafka events still retained by the broker; older data needs recovery from a verified archive.

Checkpoints are stored separately under `/home/jovyan/lakehouse/checkpoints/`. Do not delete them during normal restarts. The Gold-to-Kafka alert sink is at-least-once: a failed micro-batch retry can republish the same stable `alert_id`; consumers should deduplicate on that key.

## Scope note

Phase 6 delivers live ingestion, quality/deduplication, one-minute aggregation, feature generation, anomaly scoring and alert transport. It does not implement the Phase 10 dashboard. The current Phase 5 models are unsupervised; they detect unusual current conditions and do not establish a labelled five-minute-ahead Random Forest forecast.

## Evidence levels

A test against the public WebSocket proves that live source events can be
received and normalized. A historical replay verifies downstream processing
with real archived transactions; it does not prove sustained live scoring.
Use isolated Kafka topics, Delta output paths and checkpoints when replaying.
Pass `--data-origin historical_replay` to the Spark runner for replay only.
For an independent check, compare the resulting minute candles against verified
official daily Binance kline archives with `05_compare_exchange_candles.py`.
The Kafka check requires overlapping retention: old Delta alerts may no longer
be present in Kafka after its retention window.
