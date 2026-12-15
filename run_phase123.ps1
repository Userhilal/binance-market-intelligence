$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    & .\.venv\Scripts\python.exe ingestion/batch/download_historical.py
    if ($LASTEXITCODE) { throw 'Official historical ingestion failed' }
    & .\.venv\Scripts\python.exe tests/audit_historical.py
    if ($LASTEXITCODE) { throw 'Historical audit failed' }
    docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh machine_learning/features/01_build_market_features.py --materialize-layers
    if ($LASTEXITCODE) { throw 'Historical Delta/feature engineering failed' }
} finally { Pop-Location }
