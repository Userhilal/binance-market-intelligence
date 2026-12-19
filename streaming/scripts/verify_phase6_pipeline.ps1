param(
    [ValidateRange(62, 10080)]
    [int]$RecoveryMinutes = 1200
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    Write-Host "Refreshing official Binance closed candles for the final parity check..." -ForegroundColor Cyan
    & .\run_phase789.ps1 -Step Recover -RecoveryMinutes $RecoveryMinutes
    if ($LASTEXITCODE -ne 0) {
        throw "Official Binance recovery failed. The live/REST parity check cannot be claimed."
    }

    $command = @'
set -e
bash scripts/spark_batch.sh streaming/spark/04_verify_phase6_pipeline.py \
  --bronze-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3' \
  --silver-path '/home/jovyan/lakehouse/silver/binance_trades_realtime_v3' \
  --gold-candles-path '/home/jovyan/lakehouse/gold/binance_candles_1m_v3' \
  --gold-scores-path '/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3' \
  --gold-alerts-path '/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3' \
  --kafka-bootstrap-servers 'kafka:19092' \
  --recovery-file '/home/jovyan/work/data/raw/recovery.jsonl'
'@

    # PowerShell here-strings retain CRLF; Bash continuations require LF.
    $command = $command.Replace("`r", "")

    Write-Host "Verifying Bronze, Silver, Gold, both ML models, alert union, Kafka transport and official REST candle parity..." -ForegroundColor Cyan
    docker compose exec -T spark bash -lc $command
    if ($LASTEXITCODE -ne 0) {
        throw "Complete Phase 6 verification failed. Read the Spark output above."
    }

    Write-Host "Checking anomaly alert Kafka topic..." -ForegroundColor Cyan
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic binance.anomalies.realtime.v1
    if ($LASTEXITCODE -ne 0) { throw "Anomaly alert topic is missing or unavailable." }

    Write-Host "PHASE6_END_TO_END_VERIFICATION_PASSED" -ForegroundColor Green
}
finally {
    Pop-Location
}
