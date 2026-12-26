$ErrorActionPreference = "Stop"

Write-Host "Installing Phase 5 Python dependencies in the Spark container..." -ForegroundColor Cyan
docker compose exec -T spark bash -lc "python -m pip install --user -r /home/jovyan/work/requirements-ml.txt"
if ($LASTEXITCODE -ne 0) {
    throw "Dependency installation failed."
}

$jobs = @(
    "machine_learning/validation/02_validate_zscores_and_events.py",
    "machine_learning/preparation/01_prepare_detection_dataset.py",
    "machine_learning/detection/01_train_evaluate_anomaly_models.py"
)

foreach ($job in $jobs) {
    Write-Host "`n============================================================" -ForegroundColor Cyan
    Write-Host "Running $job" -ForegroundColor Cyan
    Write-Host "============================================================" -ForegroundColor Cyan

    $command = "set -e; /usr/local/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g --packages io.delta:delta-spark_2.13:4.0.0 --conf 'spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension' --conf 'spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog' --conf 'spark.sql.session.timeZone=UTC' /home/jovyan/work/$job"

    docker compose exec -T spark bash -lc $command
    if ($LASTEXITCODE -ne 0) {
        throw "Job failed: $job. Read the Spark error above before rerunning."
    }
}

Write-Host "`nPhase 4 and Phase 5 pipeline completed." -ForegroundColor Green
Write-Host "Reports: .\docs\anomaly_detection"
Write-Host "Models:  .\models\anomaly_detection"
