param([switch]$Retrain)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if (-not $Retrain) {
        docker compose exec -T spark python tests/verify_history.py --models
        if ($LASTEXITCODE -ne 0) { throw 'Saved model validation failed; investigate before retraining' }
        return
    }
    Write-Warning 'Retraining replaces active phase 4/5 reports/models. Original supplied evidence remains in your original ZIP. Back up local models and reports before proceeding.'
    $jobs = @('machine_learning/validation/02_validate_zscores_and_events.py','machine_learning/preparation/01_prepare_detection_dataset.py','machine_learning/detection/01_train_evaluate_anomaly_models.py')
    foreach ($job in $jobs) {
        docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh $job
        if ($LASTEXITCODE -ne 0) { throw "Job failed: $job" }
    }
    docker compose exec -T spark python tests/verify_history.py --models
    if ($LASTEXITCODE -ne 0) { throw 'New model verification failed' }
} finally { Pop-Location }
