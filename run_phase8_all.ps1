param(
    [switch]$WatchOnly,
    [ValidateRange(15, 3600)]
    [int]$PauseSeconds = 30,
    [ValidateRange(1, 120)]
    [int]$LiveWaitMinutes = 65
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = [System.IO.Path]::GetFullPath($PSScriptRoot)
$LogDirectory = Join-Path $ProjectRoot 'logs'
$MonitoringDirectory = Join-Path $ProjectRoot 'monitoring'
New-Item -ItemType Directory -Force -Path $LogDirectory, $MonitoringDirectory | Out-Null

$script:SparkBase = "/usr/local/spark/bin/spark-submit --master 'local[3]' --driver-memory 2g --packages 'io.delta:delta-spark_2.13:4.0.0' --conf 'spark.sql.session.timeZone=UTC' --conf 'spark.databricks.delta.snapshotPartitions=4'"
$script:ModelPath = '/home/jovyan/lakehouse/models/volatility-rf'
$script:MetricsPath = '/home/jovyan/work/monitoring/forecast-metrics.json'
$script:HoldoutPath = '/home/jovyan/lakehouse/gold/binance_volatility_holdout'
$script:ForecastPath = '/home/jovyan/lakehouse/gold/binance_volatility_forecast_live'
$script:UnifiedPath = '/home/jovyan/lakehouse/gold/binance_unified_candles'
$script:HistoricalPath = '/home/jovyan/lakehouse/gold/market_features'
$script:StreamPath = '/home/jovyan/lakehouse/gold/binance_candles_1m_v3'
$script:RecoveryPath = '/home/jovyan/work/data/raw/recovery.jsonl'
$script:AuditPath = '/home/jovyan/work/monitoring/phase8_convergence_audit.json'
$script:HoldoutReportPath = '/home/jovyan/work/monitoring/phase8_holdout_verification.json'
$script:SnapshotPath = '/home/jovyan/work/monitoring/snapshot.json'

function Write-PhaseLog {
    param([string]$Message, [string]$Color = 'Gray')
    $stamp = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    Write-Host "[$stamp] $Message" -ForegroundColor $Color
}

function Invoke-Docker {
    param([string[]]$Arguments, [string]$Label)
    $previous = $ErrorActionPreference
    try {
        # Windows PowerShell 5.1 can turn Docker's normal stderr progress into
        # terminating errors even when Docker exits with code 0.
        $ErrorActionPreference = 'Continue'
        & docker @Arguments 2>&1 | ForEach-Object { Write-Host ([string]$_) }
        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }
    if ($exitCode -ne 0) {
        throw "$Label failed (exit code $exitCode)."
    }
}

function Invoke-DockerCapture {
    param([string[]]$Arguments, [string]$Label)
    $previous = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $output = @(& docker @Arguments 2>&1)
        $exitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }
    if ($exitCode -ne 0) {
        $detail = ($output | ForEach-Object { [string]$_ }) -join "`n"
        throw "$Label failed (exit code $exitCode): $detail"
    }
    return (($output | ForEach-Object { [string]$_ }) -join "`n")
}

function Invoke-SparkJob {
    param([string]$RelativeScript, [string]$Arguments, [string]$Label)
    $command = "set -e; $script:SparkBase /home/jovyan/work/$RelativeScript $Arguments"
    Invoke-Docker -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', $command) -Label $Label
}

function Invoke-Phase8Converge {
    $sparkArgs = "--historical-path $script:HistoricalPath --stream-path $script:StreamPath --output-path $script:UnifiedPath --audit-json $script:AuditPath --recovery-file $script:RecoveryPath"
    Invoke-SparkJob -RelativeScript 'analytics/lakehouse/04_publish_unified_candles.py' -Arguments $sparkArgs -Label 'Phase 8 unified Gold convergence'
}

function Invoke-Phase8Score {
    $sparkArgs = "--candles-path $script:StreamPath --model-path $script:ModelPath --metrics $script:MetricsPath --output-path $script:ForecastPath --origin live_stream --last-minutes 240"
    Invoke-SparkJob -RelativeScript 'machine_learning/forecast/score.py' -Arguments $sparkArgs -Label 'Phase 8 live five-minute forecast scoring'
}

function Invoke-Phase8Export {
    $sparkArgs = "--candles $script:UnifiedPath --scores /home/jovyan/lakehouse/gold/binance_anomaly_scores_v3 --alerts /home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3 --holdout-predictions $script:HoldoutPath --forward-predictions $script:ForecastPath --metrics $script:MetricsPath --convergence-audit $script:AuditPath --output $script:SnapshotPath"
    Invoke-SparkJob -RelativeScript 'monitoring/export_snapshot.py' -Arguments $sparkArgs -Label 'Phase 8 dashboard snapshot export'
}

function Invoke-Phase8Refresh {
    Invoke-Phase8Converge
    Invoke-Phase8Score
    Invoke-Phase8Export
}

function Get-LiveForecastStatus {
    $path = Join-Path $MonitoringDirectory 'snapshot.json'
    if (-not (Test-Path -LiteralPath $path)) {
        return [pscustomobject]@{ Ready = $false; Details = @{}; Reason = 'SNAPSHOT_NOT_FOUND' }
    }
    $snapshot = Get-Content -LiteralPath $path -Raw -Encoding UTF8 | ConvertFrom-Json
    $rows = @()
    if ($snapshot.forecasts -and $snapshot.forecasts.rows) {
        $rows = @($snapshot.forecasts.rows | Where-Object { $_.data_origin -eq 'live_stream' })
    }
    $details = @{}
    $now = [DateTimeOffset]::UtcNow
    foreach ($symbol in @('BTCUSDT', 'ETHUSDT')) {
        $latest = $rows | Where-Object { $_.symbol -eq $symbol } | Sort-Object decision_time -Descending | Select-Object -First 1
        if ($null -eq $latest) {
            $details[$symbol] = [ordered]@{ available = $false }
            continue
        }
        $decision = [DateTimeOffset]::Parse([string]$latest.decision_time)
        $targetValue = if ($latest.outcome_due_at) { [string]$latest.outcome_due_at } else { [string]$latest.target_end_time }
        $target = [DateTimeOffset]::Parse($targetValue)
        $horizon = ($target - $decision).TotalSeconds
        $probability = [double]$latest.probability_high_volatility
        $fresh = ($target -gt $now) -and (($now - $decision).TotalMinutes -lt 5.0)
        $valid = ($horizon -eq 300.0) -and ($probability -ge 0.0) -and ($probability -le 1.0) -and $fresh
        $details[$symbol] = [ordered]@{
            available = $valid
            probability_high_volatility = $probability
            predict_high_volatility = [bool]$latest.predict_high_volatility
            decision_time = [string]$latest.decision_time
            target_end_time = [string]$latest.target_end_time
            outcome_due_at = $targetValue
            horizon_seconds = $horizon
            fresh = $fresh
        }
    }
    $ready = [bool]$details['BTCUSDT'].available -and [bool]$details['ETHUSDT'].available
    return [pscustomobject]@{ Ready = $ready; Details = $details; Reason = $(if ($ready) { 'LIVE_FORECASTS_READY' } else { 'WAITING_FOR_FRESH_LIVE_FORECASTS' }) }
}

function Backup-Phase8Artifacts {
    $backupPath = "/home/jovyan/work/evidence/phase8_backups/phase8-$((Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ'))"
    $command = @"
set -e
mkdir -p "$backupPath"
[ ! -e "$script:ModelPath" ] || cp -a "$script:ModelPath" "$backupPath/volatility-rf"
[ ! -e "$script:HoldoutPath" ] || cp -a "$script:HoldoutPath" "$backupPath/binance_volatility_holdout"
[ ! -f "$script:MetricsPath" ] || cp -a "$script:MetricsPath" "$backupPath/forecast-metrics.json"
echo "PHASE8_BACKUP_CREATED:$backupPath"
"@
    Invoke-Docker -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', $command) -Label 'Preserve existing Phase 8 artifacts'
}

function Invoke-Phase8Train {
    $sparkArgs = "--target realized-p90 --features-path $script:HistoricalPath --model-path $script:ModelPath --predictions-path $script:HoldoutPath --report $script:MetricsPath"
    Invoke-SparkJob -RelativeScript 'machine_learning/forecast/train.py' -Arguments $sparkArgs -Label 'Train Phase 8 Spark MLlib Random Forest (realized-p90 target)'
}

function Invoke-Phase8HoldoutVerification {
    $sparkArgs = "--predictions-path $script:HoldoutPath --model-path $script:ModelPath --historical-path $script:HistoricalPath --metrics $script:MetricsPath --report $script:HoldoutReportPath"
    Invoke-SparkJob -RelativeScript 'machine_learning/forecast/verify_holdout.py' -Arguments $sparkArgs -Label 'Rebuild and verify the complete chronological holdout'
}

function Ensure-Phase6Live {
    $pipelineCheck = Invoke-DockerCapture -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', "ps -eo args | grep -E '[0]3_run_phase6_pipeline.py' || true") -Label 'Inspect Phase 6 Spark process'
    if ($pipelineCheck -notmatch '03_run_phase6_pipeline.py') {
        Write-PhaseLog 'Phase 6 Spark streaming is not running; starting the existing pipeline without touching checkpoints.' 'Yellow'
        $pipelineScript = Join-Path $ProjectRoot 'streaming\scripts\run_phase6_pipeline.ps1'
        if (-not (Test-Path -LiteralPath $pipelineScript)) { throw 'Phase 6 launcher is missing.' }
        $pipelineArgs = "-NoProfile -ExecutionPolicy Bypass -File `"$pipelineScript`""
        $runStamp = Get-Date -Format 'yyyyMMdd-HHmmss'
        Start-Process -FilePath 'powershell.exe' -ArgumentList $pipelineArgs -WorkingDirectory $ProjectRoot -RedirectStandardOutput (Join-Path $LogDirectory ("phase8_phase6_pipeline-$runStamp.out.log")) -RedirectStandardError (Join-Path $LogDirectory ("phase8_phase6_pipeline-$runStamp.err.log")) | Out-Null
    }

    $producerProcesses = @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'python.exe'" | Where-Object {
        [string]$_.CommandLine -match 'streaming[\\/]+producer[\\/]+binance_trade_producer\.py'
    })
    if ($producerProcesses.Count -eq 0) {
        Write-PhaseLog 'No Binance WebSocket producer found; starting the real producer once.' 'Yellow'
        $python = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
        if (-not (Test-Path -LiteralPath $python)) { throw 'Project .venv Python is missing.' }
        $runStamp = Get-Date -Format 'yyyyMMdd-HHmmss'
        Start-Process -FilePath $python -ArgumentList 'streaming\producer\binance_trade_producer.py' -WorkingDirectory $ProjectRoot -RedirectStandardOutput (Join-Path $LogDirectory ("phase8_producer-$runStamp.out.log")) -RedirectStandardError (Join-Path $LogDirectory ("phase8_producer-$runStamp.err.log")) | Out-Null
    }

    $healthy = $false
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        try {
            $healthJson = Invoke-DockerCapture -Arguments @('compose', 'exec', '-T', 'spark', 'cat', '/home/jovyan/work/monitoring/stream-health.json') -Label 'Read Phase 6 stream health'
            $healthData = $healthJson | ConvertFrom-Json
            $queryProperties = @($healthData.queries.PSObject.Properties)
            $activeQueries = @($queryProperties | Where-Object { $_.Value.active -eq $true })
            if ($healthData.state -eq 'running' -and $queryProperties.Count -eq 3 -and $activeQueries.Count -eq 3) { $healthy = $true; break }
        }
        catch { }
        Start-Sleep -Seconds 3
    }
    if (-not $healthy) {
        throw 'Phase 6 stream is not healthy. The Phase 8 runner did not reset Kafka offsets or checkpoints; inspect logs/phase8_phase6_pipeline.* and monitoring/stream-health.json.'
    }
    Write-PhaseLog 'Phase 6 Kafka/Spark live pipeline is healthy; existing checkpoints are preserved.' 'Green'
}

function Test-GrafanaAndPrometheus {
    Invoke-Docker -Arguments @('compose', '-f', 'monitoring/grafana/compose.yml', 'up', '-d') -Label 'Start Grafana, Prometheus and the Binance metrics exporter'
    Invoke-Docker -Arguments @('compose', '-f', 'monitoring/grafana/compose.yml', 'restart', 'binance-exporter') -Label 'Reload the updated forecast clock in the Prometheus exporter'
    $grafanaReady = $false
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        try {
            $response = Invoke-WebRequest -Uri 'http://127.0.0.1:3000/api/health' -UseBasicParsing -TimeoutSec 5
            if ($response.StatusCode -eq 200) { $grafanaReady = $true; break }
        }
        catch { }
        Start-Sleep -Seconds 2
    }
    if (-not $grafanaReady) { throw 'Grafana did not become healthy at http://127.0.0.1:3000.' }
    foreach ($dashboardUrl in @('http://127.0.0.1:3000/d/binance-market', 'http://127.0.0.1:3000/d/binance-health')) {
        $pageReady = $false
        for ($attempt = 0; $attempt -lt 12; $attempt++) {
            try {
                $page = Invoke-WebRequest -Uri $dashboardUrl -UseBasicParsing -TimeoutSec 5
                if ($page.StatusCode -eq 200) { $pageReady = $true; break }
            }
            catch { }
            Start-Sleep -Seconds 2
        }
        if (-not $pageReady) { throw "Grafana dashboard did not load: $dashboardUrl" }
    }

    $pythonCode = @'
import json, urllib.request, urllib.parse

def query(expression):
    url = "http://prometheus:9090/api/v1/query?query=" + urllib.parse.quote(expression)
    with urllib.request.urlopen(url, timeout=8) as response:
        payload = json.load(response)
    if payload.get("status") != "success":
        raise RuntimeError(payload)
    return payload["data"]["result"]

up = query('up{job="binance-monitoring"}')
forecasts = query("binance_live_forecast_probability")
symbols = {row["metric"].get("symbol") for row in forecasts}
assert up and float(up[0]["value"][1]) == 1.0, "EXPORTER_TARGET_DOWN"
assert {"BTCUSDT", "ETHUSDT"}.issubset(symbols), "LIVE_FORECAST_METRICS_MISSING"
print("PHASE8_PROMETHEUS_METRICS_PASS", sorted(symbols))
'@
    $prometheusReady = $false
    for ($attempt = 0; $attempt -lt 24; $attempt++) {
        try {
            $result = Invoke-DockerCapture -Arguments @('compose', '-f', 'monitoring/grafana/compose.yml', 'exec', '-T', 'binance-exporter', 'python', '-c', $pythonCode) -Label 'Verify Prometheus live forecast metrics'
            if ($result -match 'PHASE8_PROMETHEUS_METRICS_PASS') { $prometheusReady = $true; break }
        }
        catch { }
        Start-Sleep -Seconds 5
    }
    if (-not $prometheusReady) { throw 'Prometheus did not expose fresh live forecast metrics for both symbols.' }
    return [pscustomobject]@{ Grafana = 'PASS'; Prometheus = 'PASS'; MarketDashboard = 'http://127.0.0.1:3000/d/binance-market'; HealthDashboard = 'http://127.0.0.1:3000/d/binance-health' }
}

if ($WatchOnly) {
    Write-PhaseLog "Phase 8 dashboard refresh worker started (every $PauseSeconds seconds)." 'Cyan'
    while ($true) {
        try {
            Invoke-Phase8Refresh
            Write-PhaseLog 'PHASE8_WATCH_REFRESH_PASSED' 'Green'
        }
        catch {
            Write-PhaseLog ("PHASE8_WATCH_REFRESH_FAILED: " + $_.Exception.Message) 'Red'
        }
        Start-Sleep -Seconds $PauseSeconds
    }
}

$transcriptPath = Join-Path $LogDirectory 'phase8_all.log'
Start-Transcript -Path $transcriptPath -Append | Out-Null
try {
    Write-PhaseLog '============================================================' 'Cyan'
    Write-PhaseLog 'BINANCE MARKET INTELLIGENCE - PHASE 8 ONE-SHOT ACCEPTANCE' 'Cyan'
    Write-PhaseLog 'Realized volatility +5m | Spark MLlib Random Forest | Live monitoring' 'Cyan'
    Write-PhaseLog '============================================================' 'Cyan'

    $required = @(
        'run_phase7_all.ps1',
        'streaming\scripts\run_phase6_pipeline.ps1',
        'streaming\scripts\create_phase6_topics.ps1',
        'streaming\producer\binance_trade_producer.py',
        'analytics\lakehouse\04_publish_unified_candles.py',
        'machine_learning\forecast\train.py',
        'machine_learning\forecast\score.py',
        'machine_learning\forecast\verify_holdout.py',
        'machine_learning\forecast\volatility.py',
        'machine_learning\forecast\contract.py',
        'monitoring\export_snapshot.py',
        'monitoring\metrics_server.py',
        'monitoring\grafana\compose.yml',
        'tests\verify_delivery.py',
        'tests\test_forecast.py',
        'tests\test_grafana_metrics.py',
        'data\raw\recovery.jsonl'
    )
    foreach ($relative in $required) {
        if (-not (Test-Path -LiteralPath (Join-Path $ProjectRoot $relative))) {
            throw "Required Phase 8 file is missing: $relative"
        }
    }

    $phase7Path = Join-Path $MonitoringDirectory 'phase7_final_validation.json'
    if (-not (Test-Path -LiteralPath $phase7Path)) { throw 'Phase 7 final validation report is missing.' }
    $phase7 = Get-Content -LiteralPath $phase7Path -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($phase7.status -ne 'PASS' -or $phase7.integrity.duplicate_keys -ne 0 -or $phase7.integrity.expected_rows_missing -ne 0 -or -not $phase7.integrity.source_union_exact) {
        throw 'Phase 7 report does not contain a clean PASS. Phase 8 will not proceed.'
    }
    Write-PhaseLog 'PHASE7_PREREQUISITE_VERIFIED' 'Green'

    # Do not allow the old Phase 7/9 watcher to race this recovery-aware writer.
    $legacyWatch = @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'powershell.exe'" | Where-Object {
        [string]$_.CommandLine -like '*run_phase789.ps1*' -and [string]$_.CommandLine -like '*Watch*'
    })
    if ($legacyWatch.Count -gt 0) { throw 'An older run_phase789.ps1 Watch worker is active. Stop that worker before Phase 8 can own the dashboard refresh.' }


    $python = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
    if (-not (Test-Path -LiteralPath $python)) { throw 'Project .venv Python is missing.' }

    Invoke-Docker -Arguments @('compose', 'up', '-d', 'kafka', 'spark') -Label 'Start Kafka and Spark'
    $ready = $false
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        try {
            $probe = Invoke-DockerCapture -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', "test -x /usr/local/spark/bin/spark-submit && test -f /home/jovyan/work/scripts/spark_batch.sh && test -s /home/jovyan/work/data/raw/recovery.jsonl && echo SPARK_READY") -Label 'Check Spark runtime'
            if ($probe -match 'SPARK_READY') { $ready = $true; break }
        }
        catch { }
        Start-Sleep -Seconds 3
    }
    if (-not $ready) { throw 'Kafka/Spark runtime or official recovery file is not ready.' }

    # Fast host-side regression tests for the saved forecast contract and metrics exporter.
    foreach ($pattern in @('test_forecast.py', 'test_grafana_metrics.py')) {
        Write-PhaseLog "Running unit tests: $pattern" 'Cyan'
        $previous = $ErrorActionPreference
        try {
            $ErrorActionPreference = 'Continue'
            & $python -m unittest discover -s tests -p $pattern -v
            $testExit = $LASTEXITCODE
        }
        finally { $ErrorActionPreference = $previous }
        if ($testExit -ne 0) { throw "Unit tests failed: $pattern" }
    }

    Ensure-Phase6Live

    # Reuse the existing model/metrics pair. Restore the delivered evidence only
    # when the active pair is incomplete; train only if no usable pair exists.
    $modelProbeCommand = "if [ -d '$script:ModelPath' ] && [ -s '$script:MetricsPath' ]; then echo ACTIVE_PAIR_READY; elif [ -d /home/jovyan/work/evidence/models/volatility-rf ] && [ -s /home/jovyan/work/evidence/forecast-metrics.json ]; then echo EVIDENCE_PAIR_READY; else echo TRAINING_REQUIRED; fi"
    $modelProbe = Invoke-DockerCapture -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', $modelProbeCommand) -Label 'Inspect existing Phase 8 model artifacts'
    if ($modelProbe -match 'EVIDENCE_PAIR_READY') {
        Write-PhaseLog 'Restoring the previously trained realized-p90 Random Forest without retraining.' 'Cyan'
        $restoreBackup = "/home/jovyan/work/evidence/phase8_backups/restore-$((Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssZ'))"
        $restore = @"
set -e
mkdir -p "$restoreBackup" /home/jovyan/lakehouse/models /home/jovyan/work/monitoring
[ ! -e "$script:ModelPath" ] || mv "$script:ModelPath" "$restoreBackup/previous-volatility-rf"
[ ! -f "$script:MetricsPath" ] || mv "$script:MetricsPath" "$restoreBackup/previous-forecast-metrics.json"
cp -a /home/jovyan/work/evidence/models/volatility-rf "$script:ModelPath"
cp /home/jovyan/work/evidence/forecast-metrics.json "$script:MetricsPath"
echo PHASE8_EVIDENCE_MODEL_RESTORED
"@
        Invoke-Docker -Arguments @('compose', 'exec', '-T', 'spark', 'bash', '-lc', $restore) -Label 'Restore the existing Phase 8 model'
    }
    elseif ($modelProbe -match 'ACTIVE_PAIR_READY') {
        Write-PhaseLog 'Existing active model and metrics found; keeping them unchanged.' 'Green'
    }
    else {
        Write-PhaseLog 'No complete model/metrics pair found; preserving any partial artifacts before training from real unified historical candles.' 'Yellow'
        Backup-Phase8Artifacts
        Invoke-Phase8Converge
        Invoke-Phase8Train
    }

    # A failed replay check triggers one controlled retrain, after copying the
    # existing model, holdout table and metrics to evidence/phase8_backups.
    $holdoutVerified = $false
    try {
        Invoke-Phase8HoldoutVerification
        $holdoutVerified = $true
    }
    catch {
        Write-PhaseLog ('Existing model/holdout pair did not pass replay verification: ' + $_.Exception.Message) 'Yellow'
        Backup-Phase8Artifacts
        Invoke-Phase8Train
        Invoke-Phase8HoldoutVerification
        $holdoutVerified = $true
    }
    if (-not $holdoutVerified) { throw 'Holdout verification did not complete.' }

    $hostHoldoutReportPath = Join-Path $MonitoringDirectory 'phase8_holdout_verification.json'
    $holdoutReport = Get-Content -LiteralPath $hostHoldoutReportPath -Raw -Encoding UTF8 | ConvertFrom-Json
    $hostMetricsReportPath = Join-Path $MonitoringDirectory 'forecast-metrics.json'
    $metrics = Get-Content -LiteralPath $hostMetricsReportPath -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($holdoutReport.holdout.mismatches -ne 0 -or $holdoutReport.holdout.rows -ne $metrics.split_rows.test) {
        throw 'Holdout report does not match the complete held-out test set.'
    }
    $wrongTarget = $false
    if ($metrics.target_kind) {
        $wrongTarget = ($metrics.target_kind -ne 'realized-p90')
    }
    elseif ($metrics.target -notmatch 'sqrt\(sum squared returns at t\+1 through t\+5\)') {
        $wrongTarget = $true
    }
    if ($wrongTarget) {
        Write-PhaseLog 'The active model uses a different target. Preserving it, then training the agreed realized-p90 target.' 'Yellow'
        Backup-Phase8Artifacts
        Invoke-Phase8Train
        Invoke-Phase8HoldoutVerification
        $holdoutReport = Get-Content -LiteralPath $hostHoldoutReportPath -Raw -Encoding UTF8 | ConvertFrom-Json
        $metrics = Get-Content -LiteralPath $hostMetricsReportPath -Raw -Encoding UTF8 | ConvertFrom-Json
        if (($metrics.target_kind -and $metrics.target_kind -ne 'realized-p90') -or $metrics.target -notmatch 'sqrt\(sum squared returns at t\+1 through t\+5\)' -or $metrics.classifier -notmatch 'RandomForestClassifier' -or $holdoutReport.holdout.mismatches -ne 0 -or $holdoutReport.holdout.rows -ne $metrics.split_rows.test) {
            throw 'The replacement model did not satisfy the realized-p90 holdout contract.'
        }
    }
    if ($metrics.classifier -notmatch 'RandomForestClassifier') { throw 'Expected Spark MLlib RandomForestClassifier.' }
    Write-PhaseLog 'BINANCE_HOLDOUT_VERIFIED' 'Green'

    # Save the previous runtime snapshot before publishing the new live one.
    $oldSnapshot = Join-Path $MonitoringDirectory 'snapshot.json'
    if (Test-Path -LiteralPath $oldSnapshot) {
        $backupSnapshot = Join-Path $MonitoringDirectory ('phase8_backups\snapshot-pre-phase8-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '.json')
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $backupSnapshot) | Out-Null
        Copy-Item -LiteralPath $oldSnapshot -Destination $backupSnapshot -Force
    }

    Write-PhaseLog 'Refreshing unified Gold with historical + live + official REST recovery.' 'Cyan'
    Invoke-Phase8Converge

    $deadline = (Get-Date).AddMinutes($LiveWaitMinutes)
    $liveStatus = $null
    do {
        Invoke-Phase8Score
        Invoke-Phase8Export
        $liveStatus = Get-LiveForecastStatus
        if ($liveStatus.Ready) { break }
        if ((Get-Date) -ge $deadline) { break }
        Write-PhaseLog 'Waiting for fresh real closed candles and a valid +5m forecast for both symbols. No data will be fabricated.' 'Yellow'
        Start-Sleep -Seconds 60
    } while ((Get-Date) -lt $deadline)

    if (-not $liveStatus -or -not $liveStatus.Ready) {
        throw ('Fresh live +5m forecasts are not yet available for both symbols. ' + ($liveStatus.Details | ConvertTo-Json -Depth 5 -Compress))
    }

    # Final converged snapshot includes the latest stream and official recovery rows.
    Invoke-Phase8Refresh
    $liveStatus = Get-LiveForecastStatus
    if (-not $liveStatus.Ready) { throw 'Live forecasts became stale during final snapshot publication.' }

    Write-PhaseLog 'Running complete Phase 6â€“9 evidence/snapshot acceptance checks.' 'Cyan'
    $previous = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        & $python tests/verify_delivery.py monitoring/snapshot.json
        $deliveryExit = $LASTEXITCODE
    }
    finally { $ErrorActionPreference = $previous }
    if ($deliveryExit -ne 0) { throw 'tests/verify_delivery.py failed against the new live snapshot.' }

    $dashboardStatus = Test-GrafanaAndPrometheus

    # Start one background sequential refresh worker so Grafana remains current.
    $existingWatch = @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'powershell.exe'" | Where-Object {
        [string]$_.CommandLine -like "*run_phase8_all.ps1*" -and [string]$_.CommandLine -like '*WatchOnly*'
    })
    if ($existingWatch.Count -gt 0) {
        $watchPid = [int]$existingWatch[0].ProcessId
    }
    else {
        $watchStamp = Get-Date -Format 'yyyyMMdd-HHmmss'
        $watchOut = Join-Path $LogDirectory ("phase8_watch-$watchStamp.out.log")
        $watchErr = Join-Path $LogDirectory ("phase8_watch-$watchStamp.err.log")
        $watchArgs = "-NoProfile -ExecutionPolicy Bypass -File `"$PSCommandPath`" -WatchOnly -PauseSeconds $PauseSeconds"
        $watchProcess = Start-Process -FilePath 'powershell.exe' -ArgumentList $watchArgs -WorkingDirectory $ProjectRoot -RedirectStandardOutput $watchOut -RedirectStandardError $watchErr -PassThru
        $watchPid = [int]$watchProcess.Id
        $watchMarker = $false
        for ($attempt = 0; $attempt -lt 36; $attempt++) {
            Start-Sleep -Seconds 5
            if (Test-Path -LiteralPath $watchOut) {
                if (Select-String -LiteralPath $watchOut -Pattern 'PHASE8_WATCH_REFRESH_PASSED' -Quiet) { $watchMarker = $true; break }
            }
            $watchProcess.Refresh()
            if ($watchProcess.HasExited) { break }
        }
        if (-not $watchMarker) { throw 'Background Phase 8 dashboard refresh worker did not complete its first refresh. Inspect logs/phase8_watch.*.log.' }
    }

    $snapshot = Get-Content -LiteralPath (Join-Path $MonitoringDirectory 'snapshot.json') -Raw -Encoding UTF8 | ConvertFrom-Json
    $report = [ordered]@{
        status = 'PASS'
        phase = '8'
        generated_at_utc = [DateTimeOffset]::UtcNow.ToString('o')
        scope = 'Spark MLlib Random Forest; realized five-minute volatility p90 target; chronological holdout; real live forecasts; Grafana/Prometheus monitoring'
        target = $metrics.target
        target_kind = $(if ($metrics.target_kind) { $metrics.target_kind } else { 'realized-p90' })
        horizon_minutes = $metrics.horizon_minutes
        classifier = $metrics.classifier
        model_uid = $holdoutReport.model_uid
        cut_times_utc = $metrics.cut_times_utc
        split_rows = $metrics.split_rows
        fit_rows = $metrics.fit_rows
        thresholds_training_only = $metrics.thresholds_training_only
        prediction_threshold_selected_on_validation = $metrics.prediction_threshold_selected_on_validation
        test_random_forest = $metrics.test_random_forest
        test_recent_volatility_baseline = $metrics.test_recent_volatility_baseline
        holdout_verification = $holdoutReport.holdout
        live_forecasts = $liveStatus.Details
        snapshot_generated_at = $snapshot.generated_at
        dashboard = $dashboardStatus
        background_refresh_pid = $watchPid
        artifacts = @('monitoring/phase8_holdout_verification.json','monitoring/phase8_convergence_audit.json','monitoring/snapshot.json','monitoring/phase8_final_validation.json')
        probabilities_calibrated = $metrics.probabilities_calibrated
        data_policy = 'No synthetic candles or labels; live_stream only for operational forecasts; historical holdout outcomes are observed after the five-minute target window.'
    }
    $finalReportPath = Join-Path $MonitoringDirectory 'phase8_final_validation.json'
    $report | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $finalReportPath -Encoding UTF8

    Write-PhaseLog '============================================================' 'Green'
    Write-PhaseLog 'PHASE8_COMPLETE_ACCEPTANCE_PASSED' 'Green'
    Write-PhaseLog "Report: $finalReportPath" 'Green'
    Write-PhaseLog "Grafana market dashboard: http://127.0.0.1:3000/d/binance-market" 'Green'
    Write-PhaseLog "Grafana pipeline health: http://127.0.0.1:3000/d/binance-health" 'Green'
    Write-PhaseLog "Live refresh worker PID: $watchPid" 'Green'
    Write-PhaseLog '============================================================' 'Green'
}
catch {
    Write-PhaseLog ('PHASE8_NOT_ACCEPTED: ' + $_.Exception.Message) 'Red'
    throw
}
finally {
    try { Stop-Transcript | Out-Null } catch { }
}

