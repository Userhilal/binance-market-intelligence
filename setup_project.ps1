
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot

try {
    if (-not (Test-Path '.venv/Scripts/python.exe')) {
        py -3.12 -m venv .venv
        if ($LASTEXITCODE) { throw 'venv failed' }
    }

    & .\.venv\Scripts\python.exe -c "import sys; assert sys.version_info[:2] in ((3, 11), (3, 12)), 'Use Python 3.11 or 3.12 for this project'; print(sys.version)"
    if ($LASTEXITCODE) { throw 'Unsupported project Python version' }

    if (-not (Test-Path '.env')) {
        Copy-Item .env.example .env
    }

    & .\.venv\Scripts\python.exe -m pip install -r requirements-phase6.txt -r requirements-ml.txt
    if ($LASTEXITCODE) { throw 'Host dependencies failed' }
    & .\.venv\Scripts\python.exe -m pip check
    if ($LASTEXITCODE) { throw 'Host dependency conflicts detected' }

    docker compose up -d kafka spark
    if ($LASTEXITCODE) { throw 'Docker Compose failed' }

    docker compose exec -T -u root spark chown jovyan:users /home/jovyan/lakehouse /home/jovyan/.ivy2
    if ($LASTEXITCODE) { throw 'Permissions failed' }

    # Install only when the locked runtime does not exist
    docker compose exec -T spark bash -lc 'set -e; runtime=/home/jovyan/lakehouse/runtime/python-locked; if [ ! -d "$runtime" ]; then mkdir -p "$(dirname "$runtime")"; stage=$(mktemp -d "${runtime}.tmp.XXXXXX"); env -u PYTHONPATH python -m pip install --ignore-installed --target "$stage" -r /home/jovyan/work/requirements-runtime.txt; env -u PYTHONPATH python -m pip install --no-deps --ignore-installed --target "$stage" delta-spark==4.0.0; mv "$stage" "$runtime"; else echo LOCKED_RUNTIME_ALREADY_EXISTS; fi'
    if ($LASTEXITCODE) { throw 'Runtime installation failed' }

    # Strict version validation
    docker compose exec -T spark python -c "import numpy,pandas,scipy,sklearn,joblib,pyspark,numba,delta; from importlib.metadata import version; modules=[(numpy,'2.2.6'),(pandas,'2.2.3'),(scipy,'1.15.3'),(sklearn,'1.7.1'),(joblib,'1.5.1'),(pyspark,'4.0.0'),(numba,'0.61.2')]; assert all(m.__version__==v for m,v in modules); assert version('delta-spark')=='4.0.0'; print('CLEAN_RUNTIME_OK')"
    if ($LASTEXITCODE) { throw 'Runtime validation failed' }

    & .\streaming\scripts\create_phase6_topics.ps1
    if ($LASTEXITCODE) { throw 'Kafka topics failed' }

    Write-Host 'SETUP_COMPLETED_SUCCESSFULLY' -ForegroundColor Green
}
finally {
    Pop-Location
}
