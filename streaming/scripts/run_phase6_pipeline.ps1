param(
    [ValidateSet('earliest', 'latest')]
    [string]$StartingOffsets = 'earliest',
    [ValidateRange(1, 3600)]
    [int]$TriggerSeconds = 5,
    [ValidateRange(1, 3600)]
    [int]$BootstrapMaxAgeHours = 1,
    [ValidateRange(61, 10000)]
    [int]$BootstrapMinutes = 120,
    [ValidateRange(0, 10000000)]
    [int]$MaxOffsetsPerTrigger = 0,
    [string]$WatermarkDelay = '2 minutes',
    [ValidateRange(0, 86400)] [int]$RunSeconds = 0,
    [switch]$DisableSqlCodegen,
    [switch]$AvailableNow
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

function Invoke-Docker {
    param([string[]]$Arguments, [string]$Label)
    $previous = $ErrorActionPreference
    try {
        # Avoid PowerShell 5.1 treating Compose progress on stderr as a failure.
        $ErrorActionPreference = 'Continue'
        & docker @Arguments 2>&1
        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }
    if ($exitCode -ne 0) { throw "$Label failed (exit code $exitCode)." }
}

try {
    $requiredFiles = @(
        '.\config\anomaly_detection.json',
        '.\models\anomaly_detection\btcusdt_anomaly_models.joblib',
        '.\models\anomaly_detection\ethusdt_anomaly_models.joblib'
    )
    foreach ($file in $requiredFiles) {
        if (-not (Test-Path -LiteralPath $file)) { throw "Required Phase 4/5 file is missing: $file" }
    }

    Write-Host 'Checking/creating Phase 6 Kafka topics...' -ForegroundColor Cyan
    & .\streaming\scripts\create_phase6_topics.ps1

    $maxOffsetsArg = if ($MaxOffsetsPerTrigger -gt 0) {
        " --max-offsets-per-trigger $MaxOffsetsPerTrigger"
    } else { '' }

    $availableArg = if ($AvailableNow) { " --available-now" } else { "" }
    $codegenArg = if ($DisableSqlCodegen) { " --disable-sql-codegen" } else { "" }
    $recoveryArg = if (Test-Path 'data/raw/recovery.jsonl') { " --recovery-file '/home/jovyan/work/data/raw/recovery.jsonl'" } else { '' }

    $command = @"
set -e
bash scripts/spark_batch.sh streaming/spark/03_run_phase6_pipeline.py \
  --kafka-bootstrap-servers 'kafka:19092' \
  --input-topic 'binance.trades.realtime.v1' \
  --alert-topic 'binance.anomalies.realtime.v1' \
  --health-file '/home/jovyan/work/monitoring/stream-health.json' \
  --bronze-path '/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3' \
  --bronze-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_trades_realtime_v3' \
  --silver-path '/home/jovyan/lakehouse/silver/binance_trades_realtime_v3' \
  --silver-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_silver_realtime_v3' \
  --gold-candles-path '/home/jovyan/lakehouse/gold/binance_candles_1m_v3' \
  --gold-features-path '/home/jovyan/lakehouse/gold/binance_features_1m_v3' \
  --gold-scores-path '/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3' \
  --gold-alerts-path '/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3' \
  --gold-checkpoint '/home/jovyan/lakehouse/checkpoints/binance_gold_realtime_v3' \
  --config '/home/jovyan/work/config/anomaly_detection.json' \
  --model-dir '/home/jovyan/work/models/anomaly_detection' \
  --historical-feature-path '/home/jovyan/lakehouse/gold/market_features' \
  --starting-offsets '$StartingOffsets' \
  --trigger-seconds $TriggerSeconds \
  --run-seconds $RunSeconds$codegenArg$availableArg \
  --watermark-delay '$WatermarkDelay' \
  --bootstrap-minutes $BootstrapMinutes \
  --bootstrap-max-age-hours $BootstrapMaxAgeHours$maxOffsetsArg$recoveryArg
"@

    # PowerShell here-strings retain CRLF; Bash continuations require LF.
    $command = $command.Replace("`r", "")

    Write-Host 'Starting complete Phase 6: Kafka -> Bronze -> Silver -> Gold -> ML alerts...' -ForegroundColor Cyan
    if ($AvailableNow) { Write-Host 'Bounded drain of retained Kafka acquisition; no historical Vision replay. Producer should already be flushed.' -ForegroundColor Yellow }
    else { Write-Host 'Keep this process running. The Binance producer is started separately if needed.' -ForegroundColor Yellow }
    Invoke-Docker -Arguments @('compose','exec','-T','spark','bash','-lc',$command) -Label 'Start Phase 6 Spark streaming pipeline'
}
finally {
    Pop-Location
}
