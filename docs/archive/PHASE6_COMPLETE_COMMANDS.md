# Phase 6 — quick commands (PowerShell)

Run from `C:\Users\hindh\projects\binance-market-anomaly`.

## Terminal 1 — Spark pipeline

```powershell
.\.venv\Scripts\Activate.ps1
docker compose up -d kafka spark
.\streaming\scripts\check_phase6_environment.ps1
.\streaming\scripts\create_phase6_topics.ps1
python -m unittest discover -s .\streaming\tests -v
python -m py_compile .\streaming\spark\03_run_phase6_pipeline.py .\streaming\spark\04_verify_phase6_pipeline.py
.\streaming\scripts\run_phase6_pipeline.ps1 -StartingOffsets earliest
```

Leave it running.

## Terminal 2 — real Binance producer

```powershell
.\.venv\Scripts\Activate.ps1
python .\streaming\producer\binance_trade_producer.py
```

Leave it running while Spark processes the trades. The 60-minute rolling features require at least 61 consecutive real minute-to-minute returns (roughly 62 complete one-minute candles) unless a recent contiguous historical warm start is available.

## Stop and verify

Stop Terminal 2 first with `Ctrl+C`, then stop Terminal 1 with `Ctrl+C`.

```powershell
.\streaming\scripts\verify_phase6_pipeline.ps1
```

Expected marker: `PHASE6_BRONZE_SILVER_GOLD_ML_VERIFICATION_PASSED`.

The complete runner uses V3 checkpoints and Delta paths. Do not delete V2 or V3 data to restart. The older Bronze-only script uses V2; do not run it as part of the complete pipeline.
