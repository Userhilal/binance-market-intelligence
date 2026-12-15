[CmdletBinding()]
param(
    [ValidateRange(62,10080)]
    [int]$RecoveryMinutes = 1200
)

# PowerShell 5.1 compatibility: Docker writes normal progress to stderr.
# Keep native stderr non-terminating and rely on each native exit code.
$ErrorActionPreference = 'Continue'
$ProjectRoot = [System.IO.Path]::GetFullPath($PSScriptRoot)
$Python = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
$Recovery = Join-Path $ProjectRoot 'data\raw\recovery.jsonl'
$LockPath = Join-Path $ProjectRoot 'monitoring\.phase789.lock'
Push-Location $ProjectRoot
$lock = $null

function Invoke-CheckedNative {
    param(
        [Parameter(Mandatory=$true)][string]$FilePath,
        [Parameter(Mandatory=$true)][string[]]$ArgumentList,
        [Parameter(Mandatory=$true)][string]$FailureMessage
    )
    & $FilePath @ArgumentList
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        throw ("{0} Exit code: {1}" -f $FailureMessage, $code)
    }
}

try {
    Write-Host '============================================================' -ForegroundColor Cyan
    Write-Host 'BINANCE MARKET INTELLIGENCE - PHASE 7 FINAL ACCEPTANCE' -ForegroundColor Cyan
    Write-Host 'Historical Batch + Live Stream + Official REST Recovery' -ForegroundColor Cyan
    Write-Host '============================================================' -ForegroundColor Cyan

    $required = @(
        'analytics\lakehouse\04_publish_unified_candles.py',
        'scripts\spark_batch.sh',
        'scripts\verify_phase7_convergence.py',
        'ingestion\batch\recover_minutes.py',
        'evidence\exchange-candle-parity.json',
        'run_phase789.ps1'
    )
    foreach ($file in $required) {
        if (-not (Test-Path -LiteralPath (Join-Path $ProjectRoot $file))) {
            throw "Required Phase 7 project file is missing: $file"
        }
    }
    if (-not (Test-Path -LiteralPath $Python)) {
        throw 'Project virtual environment is missing: .venv\Scripts\python.exe'
    }

    Write-Host "`n[1/5] Compile Phase 7 scripts..." -ForegroundColor Cyan
    Invoke-CheckedNative -FilePath $Python -ArgumentList @('-m','py_compile',
        'analytics\lakehouse\04_publish_unified_candles.py',
        'scripts\verify_phase7_convergence.py') -FailureMessage 'Python compilation failed.'
    Write-Host 'PHASE7_COMPILE_PASS' -ForegroundColor Green

    Write-Host "`n[2/5] Acquire exclusive Phase 7/8/9 data-job lock..." -ForegroundColor Cyan
    $lock = [System.IO.File]::Open($LockPath, [System.IO.FileMode]::OpenOrCreate,
        [System.IO.FileAccess]::ReadWrite, [System.IO.FileShare]::None)

    Write-Host "`n[3/5] Fetch 100% real closed Binance Spot candles for both symbols..." -ForegroundColor Cyan
    Invoke-CheckedNative -FilePath $Python -ArgumentList @(
        'ingestion\batch\recover_minutes.py','--minutes',"$RecoveryMinutes",'--output',$Recovery
    ) -FailureMessage 'Official Binance recovery failed. No synthetic data will be used.'
    if (-not (Test-Path -LiteralPath $Recovery)) { throw 'Official Binance recovery file was not created.' }

    Write-Host "`n[4/5] Converge historical + streaming + official recovery into unified Delta Gold..." -ForegroundColor Cyan
    $sparkArgs = @(
        'run','--rm','--no-deps','-T','spark','bash','scripts/spark_batch.sh',
        'analytics/lakehouse/04_publish_unified_candles.py',
        '--historical-path','/home/jovyan/lakehouse/silver/market_features',
        '--stream-path','/home/jovyan/lakehouse/gold/binance_candles_1m_v3',
        '--output-path','/home/jovyan/lakehouse/gold/binance_unified_candles',
        '--audit-json','/home/jovyan/work/monitoring/convergence-audit.json',
        '--recovery-file','/home/jovyan/work/data/raw/recovery.jsonl'
    )
    Invoke-CheckedNative -FilePath 'docker' -ArgumentList (@('compose') + $sparkArgs) `
        -FailureMessage 'Spark Phase 7 convergence job failed.'

    Write-Host "`n[5/5] Verify source union, lineage, precedence, gaps, features and official candle parity..." -ForegroundColor Cyan
    $verifyArgs = @(
        'run','--rm','--no-deps','-T','spark','bash','scripts/spark_batch.sh',
        'scripts/verify_phase7_convergence.py',
        '--historical-path','/home/jovyan/lakehouse/silver/market_features',
        '--stream-path','/home/jovyan/lakehouse/gold/binance_candles_1m_v3',
        '--unified-path','/home/jovyan/lakehouse/gold/binance_unified_candles',
        '--recovery-file','/home/jovyan/work/data/raw/recovery.jsonl',
        '--audit-json','/home/jovyan/work/monitoring/convergence-audit.json',
        '--exchange-parity-json','/home/jovyan/work/evidence/exchange-candle-parity.json',
        '--report','/home/jovyan/work/monitoring/phase7_final_validation.json'
    )
    Invoke-CheckedNative -FilePath 'docker' -ArgumentList (@('compose') + $verifyArgs) `
        -FailureMessage 'Phase 7 final acceptance failed.'

    Write-Host "`nPHASE7_LAMBDA_CONVERGENCE_ACCEPTANCE_PASSED" -ForegroundColor Green
    Write-Host 'Report: monitoring\phase7_final_validation.json' -ForegroundColor Green
}
catch {
    Write-Host ("`nPHASE7_NOT_CLOSED: {0}" -f $_.Exception.Message) -ForegroundColor Red
    exit 1
}
finally {
    if ($null -ne $lock) { $lock.Dispose() }
    Pop-Location
}
