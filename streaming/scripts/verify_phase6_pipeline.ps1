$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    $command = @'
set -e
/usr/local/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-memory 768m \
  --driver-java-options '-XX:+UseSerialGC' \
  --conf 'spark.ui.enabled=false' \
  --conf 'spark.executor.heartbeatInterval=30s' \
  --conf 'spark.network.timeout=600s' \
  --conf 'spark.sql.shuffle.partitions=4' \
  --conf 'spark.databricks.delta.snapshotPartitions=4' \
  --packages 'io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0' \
  --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' \
  --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' \
  --conf 'spark.sql.session.timeZone=UTC' \
  /home/jovyan/work/streaming/spark/04_verify_phase6_pipeline.py \
  --bronze-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3' \
  --silver-path '/home/jovyan/lakehouse/silver/binance_trades_realtime_v3' \
  --gold-candles-path '/home/jovyan/lakehouse/gold/binance_candles_1m_v3' \
  --gold-scores-path '/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3' \
  --gold-alerts-path '/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3' \
  --kafka-bootstrap-servers 'kafka:19092'
'@

    Write-Host "Verifying Bronze, Silver, Gold and live ML scoring..." -ForegroundColor Cyan
    docker compose exec -T spark bash -lc $command
    if ($LASTEXITCODE -ne 0) {
        throw "Complete Phase 6 verification failed. Read the Spark output above."
    }

    Write-Host "Checking anomaly alert Kafka topic..." -ForegroundColor Cyan
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic binance.anomalies.realtime.v1
    if ($LASTEXITCODE -ne 0) { throw "Anomaly alert topic is missing or unavailable." }
}
finally {
    Pop-Location
}
