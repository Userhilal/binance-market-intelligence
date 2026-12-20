param(
    [ValidateSet("Converge","Train","VerifyHoldout","RestoreModel","Recover","Refresh","Watch")] [string]$Step = "Refresh",
    [ValidateRange(15,3600)] [int]$PauseSeconds = 30,
    [ValidateRange(62,10080)] [int]$RecoveryMinutes = 1200,
    [ValidateSet("return-1pct","realized-p90")] [string]$Target = "return-1pct",
    [switch]$PublishSuperset
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
$lock = $null
try {
    # Prevent concurrent writers of operational tables or the RF model.
    $lock = [System.IO.File]::Open((Join-Path $PSScriptRoot 'monitoring/.phase789.lock'), 'OpenOrCreate', 'ReadWrite', 'None')
    $Root = "/home/jovyan/work"
    $Lake = "/home/jovyan/lakehouse"
    $Historical = "$Lake/silver/market_features"
    $Stream = "$Lake/gold/binance_candles_1m_v3"
    $Unified = "$Lake/gold/binance_unified_candles"
    $Recent = "$Lake/gold/binance_unified_recent_v1"
    $Tag = if ($Target -eq "return-1pct") { "return-1pct-v1" } else { "v1" }
    $Metrics = if ($Target -eq "return-1pct") { "$Root/monitoring/forecast-metrics-return-1pct-v1.json" } else { "$Root/monitoring/forecast-metrics.json" }
    $Model = "$Lake/models/volatility-rf-$Tag"
    $Holdout = "$Lake/gold/binance_volatility_holdout_$Tag"
    $Forecast = "$Lake/gold/binance_volatility_forecast_live_$Tag"
    $Ledger = "$Lake/gold/binance_volatility_forecast_ledger_$Tag"
    $Outcomes = "$Lake/gold/binance_volatility_outcomes_$Tag"
    $Audit = "$Root/monitoring/convergence-recent.json"
    $Python = Join-Path $PSScriptRoot '.venv/Scripts/python.exe'
    function SparkJob {
        docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh @args
        if ($LASTEXITCODE -ne 0) { throw "Spark job failed: $($args[0])" }
    }
    function Recover {
        if (-not (Test-Path $Python)) { throw 'Create .venv and install requirements-phase6.txt first' }
        & $Python ingestion/batch/recover_minutes.py --minutes $RecoveryMinutes
        if ($LASTEXITCODE -ne 0) { throw 'Official exchange recovery failed. Previous actual file, if any, is preserved.' }
    }
    function Converge([switch]$Bounded) {
        $out = $Unified; $auditPath = "$Root/monitoring/convergence-audit.json"
        $extra = @()
        if ($Bounded) { $out = $Recent; $auditPath = $Audit; $extra += @('--recent-minutes', "$RecoveryMinutes") }
        if (Test-Path 'data/raw/recovery.jsonl') { $extra += @('--recovery-file', "$Root/data/raw/recovery.jsonl") }
        SparkJob analytics/lakehouse/04_publish_unified_candles.py --historical-path $Historical --stream-path $Stream --output-path $out --audit-json $auditPath @extra
    }
    function Refresh {
        try { Recover } catch { Write-Warning $_ }
        if (-not (Test-Path ($Metrics.Replace($Root, $PSScriptRoot)))) { throw 'No active RF metadata. Train (preferred) or RestoreModel before Refresh.' }
        $extra = @()
        if (Test-Path 'data/raw/recovery.jsonl') { $extra += @('--recovery-file', "$Root/data/raw/recovery.jsonl") }
        SparkJob scripts/run_live_cycle.py --artifact-tag $Tag --metrics $Metrics --recent-minutes $RecoveryMinutes @extra
        & $Python monitoring/superset/market.py export monitoring/snapshot.json monitoring/superset/output/market.csv --allow-empty
        if ($LASTEXITCODE -ne 0) { throw 'Superset CSV export failed' }
        if ($PublishSuperset) {
            docker compose --env-file monitoring/superset/.env -f monitoring/superset/compose.yml exec -T market-db psql -U binance_admin -d binance -f /scripts/publish.sql
            if ($LASTEXITCODE -ne 0) { throw 'Superset PostgreSQL publication failed' }
        }
    }
    switch ($Step) {
        'Recover' { Recover }
        'Converge' { Converge }
        'Train' { SparkJob machine_learning/forecast/train.py --target $Target --historical-only --candles-path $Historical --model-path $Model --predictions-path $Holdout --report $Metrics }
        'VerifyHoldout' { SparkJob machine_learning/forecast/verify_holdout.py --historical-path $Historical --model-path $Model --predictions-path $Holdout --metrics $Metrics --report "$Root/monitoring/holdout-verification-$Tag.json" }
        'RestoreModel' {
            if ($Target -ne 'realized-p90') { throw 'Archived RF belongs to realized-p90; select -Target realized-p90 explicitly. It cannot restore return-1pct.' }
            SparkJob scripts/restore_archived_rf.py --model-path $Model --report $Metrics
            if ($LASTEXITCODE -ne 0) { throw 'Archive restoration failed' }
        }
        'Refresh' { Refresh }
        'Watch' {
            while ($true) {
                try { Refresh } catch { Write-Warning "Refresh failed: $_. Existing data are not relabeled or fabricated; retrying after pause." }
                Start-Sleep -Seconds $PauseSeconds
            }
        }
    }
} finally {
    if ($null -ne $lock) { $lock.Dispose() }
    Pop-Location
}
