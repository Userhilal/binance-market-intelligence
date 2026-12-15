$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot
try {
    $Python = Join-Path $ProjectRoot '.venv/Scripts/python.exe'
    if (-not (Test-Path -LiteralPath $Python)) {
        throw "Project virtual environment is missing. Run .\setup_project.ps1 first."
    }
    Write-Host "Starting real Binance Spot WebSocket producer for BTCUSDT and ETHUSDT..." -ForegroundColor Cyan
    & $Python .\streaming\producer\binance_trade_producer.py
    if ($LASTEXITCODE -ne 0) {
        throw "Binance producer exited with code $LASTEXITCODE. Check the producer output above."
    }
}
finally {
    Pop-Location
}
