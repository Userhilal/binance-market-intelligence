param(
    [ValidateSet("earliest", "latest")]
    [string]$StartingOffsets = "earliest",
    [ValidateRange(1, 3600)]
    [int]$TriggerSeconds = 5,
    [ValidateRange(1, 3600)]
    [int]$BootstrapMaxAgeHours = 1,
    [ValidateRange(61, 10000)]
    [int]$BootstrapMinutes = 120,
    [ValidateRange(0, 10000000)]
    [int]$MaxOffsetsPerTrigger = 0,
    [string]$WatermarkDelay = "2 minutes",
    # Checkpoints make a restart safe: Kafka offsets resume and Silver deduplicates.
    [ValidateRange(0, 100)]
    [int]$MaxRestarts = 5
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    $requiredFiles = @(
        ".\config\anomaly_detection.json",
        ".\models\anomaly_detection\btcusdt_anomaly_models.joblib",
        ".\models\anomaly_detection\ethusdt_anomaly_models.joblib"
    )
    foreach ($file in $requiredFiles) {
        if (-not (Test-Path -LiteralPath $file)) { throw "Required Phase 4/5 file is missing: $file" }
    }

    Write-Host "Checking/creating Phase 6 Kafka topics..." -ForegroundColor Cyan
    & .\streaming\scripts\create_phase6_topics.ps1
    if ($LASTEXITCODE -ne 0) { throw "Kafka topic preparation failed." }

    $maxOffsetsArg = if ($MaxOffsetsPerTrigger -gt 0) {
        " --max-offsets-per-trigger $MaxOffsetsPerTrigger"
    } else { "" }

    $command = @"
set -e
# Two drivers on the same checkpoints could write the same trades twice.
if pgrep -f '^/usr/lib/jvm/.*03_run_phase6_pipeline' >/dev/null; then
  echo 'The Phase 6 pipeline is already running in this container.' >&2; exit 3
fi
# SPARK_LOCAL_IP=127.0.0.1 also binds the Spark UI to the container loopback,
# which makes the published port 4042 unreachable. Keep only the driver there.
unset SPARK_LOCAL_IP
# The default 15 s JVM/Python handshake kills the whole stream after one memory stall.
export SPARK_AUTH_SOCKET_TIMEOUT=120
/usr/local/spark/bin/spark-submit \
  --master 'local[4]' \
  --conf 'spark.driver.host=127.0.0.1' \
  --conf 'spark.driver.bindAddress=127.0.0.1' \
  --driver-memory 2g \
  --packages 'io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0' \
  --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' \
  --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' \
  --conf 'spark.sql.session.timeZone=UTC' \
  --conf 'spark.sql.shuffle.partitions=4' \
  --conf 'spark.databricks.delta.snapshotPartitions=4' \
  --conf 'spark.ui.showConsoleProgress=false' \
  --conf 'spark.python.authenticate.socketTimeout=120s' \
  --conf 'spark.network.timeout=600s' \
  --conf 'spark.executor.heartbeatInterval=30s' \
  /home/jovyan/work/streaming/spark/03_run_phase6_pipeline.py \
  --kafka-bootstrap-servers 'kafka:19092' \
  --input-topic 'binance.trades.realtime.v1' \
  --alert-topic 'binance.anomalies.realtime.v1' \
  --health-file '/home/jovyan/work/monitoring/stream-health.json' \
  --bronze-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3' \
  --bronze-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_trades_realtime_v3' \
  --silver-path '/home/jovyan/lakehouse/silver/binance_trades_realtime_v3' \
  --silver-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_silver_realtime_v3' \
  --gold-candles-path '/home/jovyan/lakehouse/gold/binance_candles_1m_v3' \
  --gold-scores-path '/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3' \
  --gold-alerts-path '/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3' \
  --gold-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_gold_realtime_v3' \
  --config '/home/jovyan/work/config/anomaly_detection.json' \
  --model-dir '/home/jovyan/work/models/anomaly_detection' \
  --gold-features-path '/home/jovyan/lakehouse/gold/binance_features_1m_v3' \
  --gold-predictions-path '/home/jovyan/lakehouse/gold/binance_risk_predictions_v3' \
  --forecast-model-path '/home/jovyan/work/models/volatility_risk/model' \
  --forecast-metrics '/home/jovyan/work/models/volatility_risk/metrics.json' \
  --historical-feature-path '/home/jovyan/lakehouse/gold/market_features' \
  --starting-offsets '$StartingOffsets' \
  --trigger-seconds $TriggerSeconds \
  --watermark-delay '$WatermarkDelay' \
  --bootstrap-minutes $BootstrapMinutes \
  --bootstrap-max-age-hours $BootstrapMaxAgeHours$maxOffsetsArg
"@

    Write-Host "Starting complete Phase 6: Kafka -> Bronze -> Silver -> Gold -> ML alerts..." -ForegroundColor Cyan
    Write-Host "Keep this terminal running. Start the Binance producer in a second terminal." -ForegroundColor Yellow
    for ($attempt = 0; ; $attempt++) {
        $startedAt = Get-Date
        docker compose exec -T spark bash -lc $command
        # Only failures in quick succession count: a long healthy run resets the limit.
        if (((Get-Date) - $startedAt).TotalMinutes -ge 30) { $attempt = 0 }
        # 0 = finished, 3 = already running, 130/143 = stopped on request.
        if ($LASTEXITCODE -in 0, 3, 130, 143 -or $attempt -ge $MaxRestarts) { break }
        Write-Host "PHASE6_PIPELINE_RESTART $($attempt + 1)/$MaxRestarts after exit code $LASTEXITCODE"
        Start-Sleep -Seconds 10
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Complete Phase 6 streaming pipeline failed. Read the Spark error above."
    }
}
finally {
    Pop-Location
}
