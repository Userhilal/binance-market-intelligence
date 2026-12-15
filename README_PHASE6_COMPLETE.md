> **Patch correction (2026-12-15):** `run_phase6_all.ps1` was rewritten to remove a PowerShell parsing issue in the previous launcher. Replace the previous launcher with this version before running the command below.

# Phase 6 — Integrated real-time streaming pipeline

The authoritative Phase 6 execution procedure is now:

```powershell
.\run_phase6_all.ps1 -StartingOffsets earliest
```

This single orchestrator runs the Phase 6 preflight, unit tests, Python compilation, Spark model/feature parity probe, official Binance REST recovery, one real WebSocket producer, the integrated V3 streaming application, and the final end-to-end verifier.

It covers:

- **6.5** Kafka → Delta Bronze V3
- **6.6** Bronze → Silver validation, decimal typing and idempotent trade-ID deduplication
- **6.7** Silver → closed one-minute Gold OHLCV candles, with trade-ID coverage checks and quarantine
- **6.8** The same 17 ML inputs, order and signed-log transformations as Phase 5
- **6.9** Existing Phase 5 Isolation Forest and MiniBatch K-Means inference plus the rule baseline
- **6.10** Delta anomaly scores/alerts and Kafka alert publication
- **6.11** End-to-end checks for both symbols, uniqueness, finite scores, alert union, Kafka transport and recent live-candle parity against official Binance REST klines

The official REST recovery file is used only as rolling-window context and as an independent reference. It is never emitted as a live trade or live alert. No synthetic market data is generated. A zero-alert run can be valid if no real candle crosses the configured thresholds.

## Run and stop

1. Run the command above from the project root in PowerShell.
2. The script reuses an existing project producer or starts one in a separate window.
3. Let the Spark window report scored rows for both BTCUSDT and ETHUSDT.
4. Press `Ctrl+C` in the producer window first, then in the Spark window.
5. The orchestrator waits for the producer to stop and runs final verification automatically.

For detailed acceptance criteria, storage paths and troubleshooting, see [`docs/delivery/PHASE6_EXECUTION.md`](docs/delivery/PHASE6_EXECUTION.md).

## Data safety

The integrated pipeline uses the V3 tables and checkpoints. Existing V2 Bronze data, Kafka topics, Delta tables and checkpoints are preserved. Do not delete Docker volumes or checkpoints to force a replay. The old `run_phase6_bronze.ps1` and `verify_phase6_bronze.ps1` scripts are Bronze-only V2 diagnostics, not the complete Phase 6 workflow.

A successful offline test or runtime probe is not itself a live acceptance. Phase 6 is complete only after `PHASE6_END_TO_END_VERIFICATION_PASSED` is produced on the user's Windows/Docker environment with real Binance WebSocket trades.
