$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    $command = @'
set -e
/usr/local/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-memory 2g \
  --packages 'io.delta:delta-spark_2.13:4.0.0' \
  --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' \
  --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' \
  --conf 'spark.sql.session.timeZone=UTC' \
  /home/jovyan/work/streaming/spark/02_verify_bronze_delta.py \
  --delta-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v2' \
  --show-rows 10
'@

    Write-Host "Verifying Phase 6 Bronze Delta..." -ForegroundColor Cyan
    docker compose exec -T spark bash -lc $command
    if ($LASTEXITCODE -ne 0) {
        throw "Bronze Delta verification failed. Read the Spark error above."
    }
}
finally {
    Pop-Location
}
