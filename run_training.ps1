# Rebuild the historical tables and retrain both ML branches from the official archives.
# Stop the live Spark jobs first: this needs their memory. The producer and Kafka can go on.
param(
    [ValidateSet("Features","Anomalies","Risk","Reference","Verify")]
    [string[]]$Steps = @("Features","Anomalies","Risk","Reference","Verify")
)
$ErrorActionPreference = "Stop"
$Root = "/home/jovyan/work"
Push-Location $PSScriptRoot
try {
    docker compose exec -T spark python streaming/scripts/request_phase6_stop.py --require-idle
    if ($LASTEXITCODE -ne 0) { throw "Live Spark jobs are running, or the Spark service is stopped. See the message above." }
    $Gold = "/home/jovyan/lakehouse/gold"
    $Risk = "/home/jovyan/lakehouse/models/volatility-rf-return-1pct-v2"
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
        Risk = @("machine_learning/forecast/train.py --features-path $Gold/market_features --model-path $Risk --predictions-path $Gold/binance_volatility_holdout_return-1pct-v2 --report $Root/models/volatility_risk/metrics.json")
        Reference = @("machine_learning/monitoring/build_reference.py --metrics $Root/models/volatility_risk/metrics.json --thresholds $Root/docs/anomaly_detection/model_thresholds.json --output $Root/models/monitoring_reference.json")
        Verify = @(
            "machine_learning/forecast/verify_holdout.py --historical-path $Gold/market_features --predictions-path $Gold/binance_volatility_holdout_return-1pct-v2 --model-path $Root/models/volatility_risk/model --metrics $Root/models/volatility_risk/metrics.json --report $Root/evidence/risk-holdout-verification.json",
            "streaming/scripts/phase6_runtime_probe.py")
    }
    foreach ($step in $Jobs.Keys | Where-Object { $Steps -contains $_ }) {
        foreach ($job in $Jobs[$step]) {
            Write-Host "=== $step | $(($job -split ' ')[0]) | $((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) UTC"
            docker compose exec -T spark bash scripts/spark_batch.sh @($job -split ' ')
            if ($LASTEXITCODE -ne 0) { throw "Job failed: $job" }
        }
        if ($step -eq "Risk") {
            # The versioned copy is the one that the live stream loads.
            docker compose exec -T spark bash -c "set -e; rm -rf $Root/models/volatility_risk/model; cp -r $Risk $Root/models/volatility_risk/model; find $Root/models/volatility_risk -name '.*.crc' -delete"
            if ($LASTEXITCODE -ne 0) { throw "Could not copy the risk model into the repository." }
        }
    }
    # Digests checked by delivery/manage.py before any installed model is loaded.
    docker compose exec -T spark python scripts/write_model_manifest.py
    if ($LASTEXITCODE -ne 0) { throw "Could not update models/manifest.json." }
    Write-Host "TRAINING_CHAIN_COMPLETED $((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) UTC"
}
finally { Pop-Location }
