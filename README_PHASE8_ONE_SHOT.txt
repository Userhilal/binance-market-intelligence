BINANCE MARKET INTELLIGENCE - PHASE 8 ONE-SHOT RUNNER

PATCH CONTENTS
- run_phase8_all.ps1
- monitoring/metrics_server.py (fixes the forecast expiry clock)
- tests/test_grafana_metrics.py (adds regression tests for that clock)
- streaming/scripts/run_phase6_pipeline.ps1 and create_phase6_topics.ps1 (safe native-command handling for Windows PowerShell 5.1)

INSTALL
1) Extract the ZIP contents directly into the root of your project folder, beside:
   docker-compose.yml, run_phase7_all.ps1, machine_learning/, monitoring/, streaming/.
   Keep the folder structure in the ZIP. Allow the two targeted files under
   monitoring/ and tests/ to be replaced by the patched versions.

2) Open PowerShell in the project root and run this ONE command:
   powershell -NoProfile -ExecutionPolicy Bypass -File .\run_phase8_all.ps1

WHAT IT DOES
- Confirms the Phase 7 final report is PASS.
- Keeps existing Kafka offsets and Spark checkpoints; does not delete or reset them.
- Starts Phase 6 streaming/producer only if they are not already running. The Phase 6 launchers are patched to tolerate Docker Compose stderr progress in Windows PowerShell 5.1.
- Reuses the existing realized-p90 Spark MLlib Random Forest and metrics when available.
- Restores the delivered model only if the active model/metrics pair is incomplete.
- Replays the saved chronological holdout against the actual model. If that pair cannot
  be verified, it backs up the existing model, holdout Delta table and metrics before
  one controlled retraining from real historical candles.
- Converges historical + live + official REST recovery into Unified Gold. The official
  recovery JSONL is explicitly included; the old Phase 7 result is not silently dropped.
- Scores only actual live_stream candles and waits up to 65 minutes for fresh +5m
  forecasts for both BTCUSDT and ETHUSDT if the live history is not yet contiguous.
- Exports a real dashboard snapshot and runs tests/verify_delivery.py against it.
- Starts Grafana + Prometheus, checks fresh forecast metrics for both symbols, and
  starts one sequential background refresh worker.

FORECAST CLOCK FIX
The fifth target candle's open is target_end_time. Its close and the completed
five-minute outcome become observable at outcome_due_at. The Prometheus exporter now
uses outcome_due_at for the five-minute expiry timestamp when present, so it does not
reject valid predictions or expire them one minute early. The existing legacy test
format without outcome_due_at remains supported.

OUTPUTS
- monitoring/phase8_holdout_verification.json
- monitoring/phase8_convergence_audit.json
- monitoring/snapshot.json
- monitoring/phase8_final_validation.json
- logs/phase8_all.log
- timestamped logs/phase8_watch-*.out.log and logs/phase8_watch-*.err.log

IMPORTANT
- No synthetic candles or labels are generated.
- The primary target remains realized five-minute volatility above each symbol's
  training-only 90th percentile. The fixed 1% return variant is not substituted.
- Existing model/metrics/holdout artifacts are copied to evidence/phase8_backups
  before any fallback retraining.
- Delta history is retained; no VACUUM, checkpoint deletion, Kafka offset reset,
  or container-volume deletion is performed.
- The background refresh worker runs sequentially. Do not start another manual
  refresh loop in parallel.
- The script prints PHASE8_COMPLETE_ACCEPTANCE_PASSED only after the live forecasts,
  holdout verification, snapshot acceptance, Grafana health and Prometheus metrics pass.
  If live candles are insufficient after 65 minutes, it stops without fabricating data.
