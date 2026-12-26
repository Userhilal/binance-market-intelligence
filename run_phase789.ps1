param(
    [ValidateSet("Converge","Refresh","Watch")] [string]$Step = "Refresh",
    # Watch refreshes on each new candle or score; this is only the longest wait.
    [ValidateRange(15,3600)] [int]$PauseSeconds = 120,
    # Converge rewrites the full 12-month Gold table (~75 MB per version).
    # Watch therefore republishes it once per interval, not on every cycle.
    [ValidateRange(5,1440)] [int]$ConvergeEveryMinutes = 360
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    # No UI for these short jobs: port 4040 (published as 4042) belongs to the stream.
    $Spark = "/usr/local/spark/bin/spark-submit --master 'local[3]' --driver-memory 2g --packages 'io.delta:delta-spark_2.13:4.0.0' --conf 'spark.sql.session.timeZone=UTC' --conf 'spark.databricks.delta.snapshotPartitions=4' --conf 'spark.ui.enabled=false' --conf 'spark.ui.showConsoleProgress=false' "
    # Live scoring/export only read bounded tables; keep them small beside the 2g streaming driver.
    $SparkLight = $Spark.Replace("local[3]", "local[2]").Replace("--driver-memory 2g", "--driver-memory 1g")
    # The refresh runs for hours next to the stream in one memory-limited container.
    $SparkLive = $SparkLight.Replace("--driver-memory 1g", "--driver-memory 640m --driver-java-options '-XX:+UseSerialGC' --conf 'spark.network.timeout=600s' --conf 'spark.executor.heartbeatInterval=30s'")
    # The timeouts above matter: a stalled PC once made Spark drop its own local executor.
    $Root = "/home/jovyan/work"
    $HomeDelta = "/home/jovyan/lakehouse"
    $Historical = "$HomeDelta/gold/market_features"
    $Stream = "$HomeDelta/gold/binance_candles_1m_v3"
    $Unified = "$HomeDelta/gold/binance_unified_candles"
    $Audit = "$Root/monitoring/convergence-audit.json"
    $Metrics = "$Root/models/volatility_risk/metrics.json"
    $Holdout = "$HomeDelta/gold/binance_risk_holdout"
    $Forecast = "$HomeDelta/gold/binance_risk_predictions_v3"
    $Converge = "$Spark $Root/analytics/lakehouse/04_publish_unified_candles.py --historical-path $Historical --stream-path $Stream --output-path $Unified --audit-json $Audit"
    $Export = "$Spark $Root/monitoring/export_snapshot.py --candles $Unified --scores $HomeDelta/gold/binance_anomaly_scores_v3 --alerts $HomeDelta/gold/binance_anomaly_alerts_v3 --holdout-predictions $Holdout --forward-predictions $Forecast --metrics $Metrics --convergence-audit $Audit --output $Root/monitoring/snapshot.json"
    # One warm Spark session exports the results that the stream writes, and follows the models.
    $Live = "$SparkLive $Root/monitoring/live_refresh.py --candles $Stream --scores $HomeDelta/gold/binance_anomaly_scores_v3 --alerts $HomeDelta/gold/binance_anomaly_alerts_v3 --metrics $Metrics --forecast-path $Forecast --features $HomeDelta/gold/binance_features_1m_v3 --silver $HomeDelta/silver/binance_trades_realtime_v3 --drift-reference $Root/models/monitoring_reference.json --monitoring-output $Root/monitoring/model-monitoring.json --monitoring-history $HomeDelta/gold/binance_model_monitoring --holdout-predictions $Holdout --convergence-audit $Audit --output $Root/monitoring/snapshot.json --pause-seconds $PauseSeconds --run-minutes $ConvergeEveryMinutes"
    $Refresh = "set -e; $Converge; $Export"
    if ($Step -eq "Watch") {
        # A single sequential worker; do not run a manual Refresh in parallel.
        Write-Host "Grafana live refresh running. Press Ctrl+C to stop."
        # Each cycle rebuilds the snapshot from Delta, so restarting loses nothing.
        for ($failures = 0; ; ) {
            $startedAt = Get-Date
            docker compose exec -T spark bash -lc "set -e; $Live; $($Converge.Replace($Spark, $SparkLight))"
            $code = $LASTEXITCODE
            if ($code -in 130, 143) { break }
            if ($code -eq 0 -or ((Get-Date) - $startedAt).TotalMinutes -ge 30) { $failures = 0 }
            if ($code -ne 0) {
                $failures++
                if ($failures -gt 5) { throw "Grafana live refresh failed; inspect Spark output." }
                Write-Host "LIVE_REFRESH_RESTART $failures/5 after exit code $code"
                Start-Sleep -Seconds 10
            }
        }
    }
    $Command = switch ($Step) {
        "Converge" { $Converge }
        "Refresh" { $Refresh }
    }
    docker compose exec -T spark bash -lc $Command
    if ($LASTEXITCODE -ne 0) { throw "Binance data job failed: $Step" }
} finally {
    Pop-Location
}
