# Rebuild the historical tables and retrain both ML branches from the official archives.
# Stop the live Spark jobs first: this needs their memory. The producer and Kafka can go on.
param(
    [ValidateSet("Features","Anomalies","Risk","Reference","Verify")]
    [string[]]$Steps = @("Features","Anomalies","Risk","Reference","Verify"),
    # Repository folder seen from the container; only differs for an isolated copy.
    [string]$Root = "/home/jovyan/work"
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    docker exec binance-spark-1 pgrep -f "^/usr/lib/jvm/.*(03_run_phase6_pipeline|live_refresh)" | Out-Null
    if ($LASTEXITCODE -eq 0) { throw "Live Spark jobs are running. Stop them before training." }
    $Gold = "/home/jovyan/lakehouse/gold"
    $Risk = "/home/jovyan/lakehouse/models/volatility-risk"
    $Submit = "/usr/local/spark/bin/spark-submit --master 'local[4]' --driver-memory 2500m --packages 'io.delta:delta-spark_2.13:4.0.0' --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' --conf 'spark.sql.session.timeZone=UTC' --conf 'spark.databricks.delta.snapshotPartitions=4' --conf 'spark.ui.enabled=false' --conf 'spark.ui.showConsoleProgress=false'"
    $Jobs = [ordered]@{
        Features = @(
            "machine_learning/features/01_build_market_features.py --materialize-layers",
            "machine_learning/validation/01_feature_readiness_audit.py",
            "machine_learning/validation/02_validate_zscores_and_events.py")
        Anomalies = @(
            "machine_learning/preparation/01_prepare_detection_dataset.py",
            "machine_learning/detection/01_train_evaluate_anomaly_models.py",
            "machine_learning/validation/03_alert_overlap_audit.py",
            "machine_learning/validation/04_monthly_score_drift_audit.py")
        Risk = @("machine_learning/forecast/train.py --features-path $Gold/market_features --model-path $Risk --predictions-path $Gold/binance_risk_holdout --report $Root/models/volatility_risk/metrics.json")
        Reference = @("machine_learning/monitoring/build_reference.py --metrics $Root/models/volatility_risk/metrics.json --thresholds $Root/docs/anomaly_detection/model_thresholds.json --output $Root/models/monitoring_reference.json")
        Verify = @(
            "machine_learning/forecast/verify_holdout.py --historical-path $Gold/market_features --predictions-path $Gold/binance_risk_holdout --model-path $Root/models/volatility_risk/model --metrics $Root/models/volatility_risk/metrics.json --report $Root/evidence/risk-holdout-verification.json",
            "streaming/scripts/phase6_runtime_probe.py")
    }
    foreach ($step in $Jobs.Keys | Where-Object { $Steps -contains $_ }) {
        foreach ($job in $Jobs[$step]) {
            Write-Host "=== $step | $(($job -split ' ')[0]) | $((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) UTC"
            docker exec -w $Root -e BINANCE_PROJECT_ROOT=/home/jovyan/work -e BINANCE_FEATURE_REPORT_DIR=$Root/docs/feature_engineering binance-spark-1 bash -lc "$Submit $Root/$job"
            if ($LASTEXITCODE -ne 0) { throw "Job failed: $job" }
        }
        if ($step -eq "Risk") {
            # The versioned copy is the one that the live stream loads.
            docker exec binance-spark-1 bash -lc "set -e; rm -rf $Root/models/volatility_risk/model; cp -r $Risk $Root/models/volatility_risk/model; find $Root/models/volatility_risk -name '.*.crc' -delete"
            if ($LASTEXITCODE -ne 0) { throw "Could not copy the risk model into the repository." }
        }
    }
    Write-Host "TRAINING_CHAIN_COMPLETED $((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) UTC"
}
finally { Pop-Location }
