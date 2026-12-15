param(
    [switch]$Once,
    [ValidateSet("earliest", "latest")]
    [string]$StartingOffsets = "earliest",
    [ValidateRange(1, 3600)]
    [int]$TriggerSeconds = 5,
    [ValidateRange(0, 10000000)]
    [int]$MaxOffsetsPerTrigger = 0
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    $onceArg = if ($Once) { " --once" } else { "" }
    $maxOffsetsArg = if ($MaxOffsetsPerTrigger -gt 0) {
        " --max-offsets-per-trigger $MaxOffsetsPerTrigger"
    } else { "" }

    $command = @"
set -e
/usr/local/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-memory 2g \
  --packages 'io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0' \
  --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' \
  --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' \
  --conf 'spark.sql.session.timeZone=UTC' \
  /home/jovyan/work/streaming/spark/01_kafka_to_bronze.py \
  --kafka-bootstrap-servers 'kafka:19092' \
  --topic 'binance.trades.realtime.v1' \
  --delta-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v2' \
  --checkpoint-path '/home/jovyan/lakehouse/checkpoints/binance_trades_realtime_v2' \
  --starting-offsets '$StartingOffsets' \
  --trigger-seconds $TriggerSeconds$maxOffsetsArg$onceArg
"@

    Write-Host "Starting Phase 6 Kafka -> Delta Bronze..." -ForegroundColor Cyan
    docker compose exec -T spark bash -lc $command
    if ($LASTEXITCODE -ne 0) {
        throw "Spark Bronze streaming job failed. Read the Spark error above."
    }
}
finally {
    Pop-Location
}
