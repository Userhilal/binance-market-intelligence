# Runs with a mock Docker function: validates interpolation only, never claims live.
$ErrorActionPreference = 'Stop'
$global:CapturedPipeline = $null
function global:docker {
    $global:LASTEXITCODE = 0
    if ($args -contains '-lc') {
        $global:CapturedPipeline = [string]$args[-1]
    }
}
try {
    & "$PSScriptRoot/../streaming/scripts/run_phase6_pipeline.ps1" -StartingOffsets latest -TriggerSeconds 7 -WatermarkDelay '3 minutes' -MaxOffsetsPerTrigger 1234 -RunSeconds 45 -DisableSqlCodegen
    $command = $global:CapturedPipeline
    if ($command.Contains("`r")) { throw 'Bash command contains Windows CR characters' }
    foreach ($expected in @('bash scripts/spark_batch.sh streaming/spark/03_run_phase6_pipeline.py', "--starting-offsets 'latest'", '--trigger-seconds 7', "--watermark-delay '3 minutes'", '--max-offsets-per-trigger 1234', '--run-seconds 45', '--disable-sql-codegen', 'binance_candles_1m_v3')) {
        if (-not $command.Contains($expected)) { throw "Missing interpolated argument: $expected" }
    }
    if ($command.Contains('spark-submit')) { throw 'Wrapper bypassed' }
    & "$PSScriptRoot/../streaming/scripts/run_phase6_pipeline.ps1" -AvailableNow
    if (-not $global:CapturedPipeline.Contains('--available-now')) { throw 'Bounded drain argument missing' }
    Write-Output 'POWERSHELL_INTERPOLATION_MOCK_PASS (no Docker execution)'
} finally {
    Remove-Item Function:\docker
}
