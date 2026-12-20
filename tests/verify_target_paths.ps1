$ErrorActionPreference = 'Stop'
$global:CapturedTrain = $null
function global:docker { $global:CapturedTrain = @($args); $global:LASTEXITCODE = 0 }
try {
    & "$PSScriptRoot/../run_phase789.ps1" -Step Train -Target return-1pct
    $line = $global:CapturedTrain -join ' '
    foreach ($expected in @('--target return-1pct', 'volatility-rf-return-1pct-v1', 'binance_volatility_holdout_return-1pct-v1', 'forecast-metrics-return-1pct-v1.json')) {
        if (-not $line.Contains($expected)) { throw "Missing target isolation: $expected" }
    }
    if ($line.Contains('--overwrite-existing')) { throw 'Unexpected overwrite permission' }
    Write-Output 'TARGET_PATHS_MOCK_PASS (no training executed)'
} finally { Remove-Item Function:\docker }
