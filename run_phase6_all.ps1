param(
    [ValidateSet('earliest', 'latest')]
    [string]$StartingOffsets = 'earliest',
    [ValidateRange(1, 3600)]
    [int]$TriggerSeconds = 5,
    [ValidateRange(1, 3600)]
    [int]$BootstrapMaxAgeHours = 1,
    [ValidateRange(61, 10000)]
    [int]$BootstrapMinutes = 120,
    [ValidateRange(62, 10080)]
    [int]$RecoveryMinutes = 1200,
    [ValidateRange(0, 10000000)]
    [int]$MaxOffsetsPerTrigger = 0,
    [switch]$DisableSqlCodegen
)

$ErrorActionPreference = 'Stop'
$ProjectRoot = [System.IO.Path]::GetFullPath($PSScriptRoot)
$Python = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
$pipelineStarted = $false
$verificationFailed = $false
$runFailed = $false
Push-Location $ProjectRoot

function Get-Phase6ProducerProcesses {
    $rootPrefix = $ProjectRoot
    if (-not $rootPrefix.EndsWith([System.IO.Path]::DirectorySeparatorChar.ToString())) {
        $rootPrefix += [System.IO.Path]::DirectorySeparatorChar
    }

    $allProcesses = Get-CimInstance -ClassName Win32_Process -Filter "Name = 'python.exe'"
    $matchingProcesses = @(
        $allProcesses | Where-Object {
            $commandLine = [string]$_.CommandLine
            $executablePath = [string]$_.ExecutablePath
            ($commandLine -match 'streaming[\\/]+producer[\\/]+binance_trade_producer\.py') -and
            ($executablePath.Length -gt 0) -and
            $executablePath.StartsWith($rootPrefix, [System.StringComparison]::OrdinalIgnoreCase)
        }
    )
    return $matchingProcesses
}

function Test-Phase6ProducerRunning {
    $currentProcesses = @(Get-Phase6ProducerProcesses)
    return ($currentProcesses.Count -gt 0)
}


function Invoke-Phase6Docker {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Arguments,
        [switch]$Quiet
    )

    $dockerCommand = Get-Command -Name 'docker' -CommandType Application -ErrorAction Stop |
        Select-Object -First 1

    $token = [Guid]::NewGuid().ToString('N')
    $stdoutPath = Join-Path $env:TEMP ("phase6_docker_{0}_{1}.stdout.log" -f $PID, $token)
    $stderrPath = Join-Path $env:TEMP ("phase6_docker_{0}_{1}.stderr.log" -f $PID, $token)

    # Start-Process keeps Docker's native stderr separate from PowerShell's
    # error stream. This is required for Windows PowerShell 5.1 when the
    # caller uses $ErrorActionPreference = 'Stop'.
    $argumentLine = [string]::Join(' ', $Arguments)

    try {
        $process = Start-Process `
            -FilePath $dockerCommand.Source `
            -ArgumentList $argumentLine `
            -NoNewWindow `
            -Wait `
            -PassThru `
            -RedirectStandardOutput $stdoutPath `
            -RedirectStandardError $stderrPath `
            -ErrorAction Stop

        if (-not $Quiet) {
            if (Test-Path -LiteralPath $stdoutPath) {
                Get-Content -LiteralPath $stdoutPath | ForEach-Object {
                    Write-Host -Object $_
                }
            }

            if (Test-Path -LiteralPath $stderrPath) {
                Get-Content -LiteralPath $stderrPath | ForEach-Object {
                    Write-Host -Object $_ -ForegroundColor DarkYellow
                }
            }
        }

        return [int]$process.ExitCode
    }
    finally {
        # Delete only the two temporary log files created by this invocation.
        # Use .NET file operations so the safety contract test can distinguish
        # temporary-log cleanup from any operation on project data/checkpoints.
        foreach ($temporaryPath in @($stdoutPath, $stderrPath)) {
            if ([System.IO.File]::Exists($temporaryPath)) {
                try {
                    [System.IO.File]::Delete($temporaryPath)
                }
                catch {
                    # A leftover temp log is harmless; never affect pipeline data.
                }
            }
        }
    }
}

try {
    Write-Host '============================================================' -ForegroundColor Cyan
    Write-Host 'BINANCE MARKET INTELLIGENCE - PHASE 6.5 TO 6.11' -ForegroundColor Cyan
    Write-Host '============================================================' -ForegroundColor Cyan

    if (-not (Test-Path -LiteralPath $Python)) {
        throw 'Project virtual environment missing. Run .\setup_project.ps1 first.'
    }

    $requiredFiles = @(
        '.env',
        'config/anomaly_detection.json',
        'models/anomaly_detection/btcusdt_anomaly_models.joblib',
        'models/anomaly_detection/ethusdt_anomaly_models.joblib',
        'scripts/spark_batch.sh',
        'run_phase789.ps1',
        'streaming/spark/03_run_phase6_pipeline.py',
        'streaming/spark/04_verify_phase6_pipeline.py',
        'streaming/scripts/phase6_runtime_probe.py',
        'streaming/scripts/run_phase6_producer.ps1'
    )
    foreach ($relativeFile in $requiredFiles) {
        $absoluteFile = Join-Path $ProjectRoot $relativeFile
        if (-not (Test-Path -LiteralPath $absoluteFile)) {
            throw ('Required project file is missing: {0}' -f $relativeFile)
        }
    }

    Write-Host "`n[1/7] Starting Kafka and Spark containers..." -ForegroundColor Cyan

    $dockerUpExitCode = Invoke-Phase6Docker -Arguments @(
        'compose', 'up', '-d', 'kafka', 'spark'
    )
    if ($dockerUpExitCode -ne 0) {
        throw ('Docker Compose could not start Kafka and Spark (exit code {0}).' -f $dockerUpExitCode)
    }

    $dockerPsExitCode = Invoke-Phase6Docker -Arguments @('compose', 'ps')
    if ($dockerPsExitCode -ne 0) {
        throw ('Could not inspect Docker Compose services (exit code {0}).' -f $dockerPsExitCode)
    }

    $servicesReady = $false
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        $kafkaExitCode = Invoke-Phase6Docker -Quiet -Arguments @(
            'compose', 'exec', '-T', 'kafka',
            '/opt/kafka/bin/kafka-topics.sh',
            '--bootstrap-server', 'localhost:9092', '--list'
        )
        $kafkaReady = ($kafkaExitCode -eq 0)

        $sparkExitCode = Invoke-Phase6Docker -Quiet -Arguments @(
            'compose', 'exec', '-T', 'spark',
            'bash', '-lc',
            '"test -x /usr/local/spark/bin/spark-submit && test -f /home/jovyan/work/scripts/spark_batch.sh"'
        )
        $sparkReady = ($sparkExitCode -eq 0)
        if ($kafkaReady -and $sparkReady) {
            $servicesReady = $true
            break
        }
        Start-Sleep -Seconds 3
    }
    if (-not $servicesReady) { throw 'Kafka/Spark did not become ready within 120 seconds.' }

    Write-Host "`n[2/7] Creating/checking the two Kafka topics..." -ForegroundColor Cyan
    & .\streaming\scripts\create_phase6_topics.ps1
    if ($LASTEXITCODE -ne 0) { throw 'Kafka topic preparation failed.' }

    Write-Host "`n[3/7] Checking the environment and Phase 6 unit tests..." -ForegroundColor Cyan
    & .\streaming\scripts\check_phase6_environment.ps1
    if ($LASTEXITCODE -ne 0) { throw 'Phase 6 environment check failed.' }

    & $Python -m unittest discover -s .\streaming\tests -v
    if ($LASTEXITCODE -ne 0) { throw 'Phase 6 unit tests failed.' }

    $compileFiles = @(
        '.\streaming\producer\binance_trade_producer.py',
        '.\streaming\spark\01_kafka_to_bronze.py',
        '.\streaming\spark\03_run_phase6_pipeline.py',
        '.\streaming\spark\04_verify_phase6_pipeline.py',
        '.\streaming\scripts\phase6_runtime_probe.py'
    )
    & $Python -m py_compile @compileFiles
    if ($LASTEXITCODE -ne 0) { throw 'Phase 6 Python compilation failed.' }
    Write-Host 'PHASE6_STATIC_CHECKS_PASSED' -ForegroundColor Green

    Write-Host "`n[4/7] Verifying Phase 5 models and exact feature parity in Spark..." -ForegroundColor Cyan
    $runtimeProbeExitCode = Invoke-Phase6Docker -Arguments @(
        'compose', 'exec', '-T', 'spark',
        'bash', 'scripts/spark_batch.sh',
        'streaming/scripts/phase6_runtime_probe.py'
    )
    if ($runtimeProbeExitCode -ne 0) {
        throw ('Phase 6 runtime/model integration probe failed (exit code {0}). No stream was started.' -f $runtimeProbeExitCode)
    }

    Write-Host "`n[5/7] Fetching real, closed Binance REST candles for context..." -ForegroundColor Cyan
    & .\run_phase789.ps1 -Step Recover -RecoveryMinutes $RecoveryMinutes
    if ($LASTEXITCODE -ne 0) { throw 'Official Binance recovery failed. No synthetic context will be used.' }

    Write-Host "`n[6/7] Ensuring one real WebSocket producer is running..." -ForegroundColor Cyan
    $producerProcesses = @(Get-Phase6ProducerProcesses)
    if ($producerProcesses.Count -gt 1) {
        throw 'Multiple producer processes from this project are running. Stop the duplicates and rerun to avoid duplicate trade publication.'
    }

    if ($producerProcesses.Count -eq 1) {
        $producerPidList = @($producerProcesses | ForEach-Object { [string]$_.ProcessId }) -join ', '
        Write-Host ('Reusing existing producer process: {0}' -f $producerPidList) -ForegroundColor Green
    }
    else {
        $producerLauncher = Join-Path $ProjectRoot 'streaming\scripts\run_phase6_producer.ps1'
        $powerShellExe = Join-Path $PSHOME 'powershell.exe'
        if (-not (Test-Path -LiteralPath $powerShellExe)) {
            $powerShellExe = Join-Path $PSHOME 'pwsh.exe'
        }
        if (-not (Test-Path -LiteralPath $powerShellExe)) {
            throw 'Could not locate powershell.exe or pwsh.exe to start the producer window.'
        }

        $argumentLine = '-NoProfile -ExecutionPolicy Bypass -File "{0}"' -f $producerLauncher
        Start-Process -FilePath $powerShellExe -ArgumentList $argumentLine -WorkingDirectory $ProjectRoot -ErrorAction Stop | Out-Null

        $producerProcesses = @()
        for ($attempt = 0; $attempt -lt 15 -and $producerProcesses.Count -eq 0; $attempt++) {
            Start-Sleep -Seconds 2
            $producerProcesses = @(Get-Phase6ProducerProcesses)
        }
        if ($producerProcesses.Count -eq 0) {
            throw 'The producer did not start. Check the separate producer PowerShell window.'
        }

        $producerPidList = @($producerProcesses | ForEach-Object { [string]$_.ProcessId }) -join ', '
        Write-Host ('Producer started in a separate PowerShell window. PID(s): {0}' -f $producerPidList) -ForegroundColor Green
    }

    Write-Host "`n[7/7] Starting the integrated V3 streaming pipeline..." -ForegroundColor Cyan
    Write-Host 'Keep this terminal running until both symbols have scored rows.' -ForegroundColor Yellow
    Write-Host 'To finish: press Ctrl+C in the producer window first, then Ctrl+C in this Spark window. Final verification will run automatically.' -ForegroundColor Yellow

    $pipelineStarted = $true
    try {
        & .\streaming\scripts\run_phase6_pipeline.ps1 `
            -StartingOffsets $StartingOffsets `
            -TriggerSeconds $TriggerSeconds `
            -BootstrapMaxAgeHours $BootstrapMaxAgeHours `
            -BootstrapMinutes $BootstrapMinutes `
            -MaxOffsetsPerTrigger $MaxOffsetsPerTrigger `
            -DisableSqlCodegen:$DisableSqlCodegen

        if ($LASTEXITCODE -ne 0) {
            $runFailed = $true
            Write-Warning ('Spark streaming returned exit code {0}. The final verifier will check persisted outputs.' -f $LASTEXITCODE)
        }
    }
    catch {
        $runFailed = $true
        $pipelineError = $_.Exception.Message
        Write-Warning ('Spark streaming ended: {0}' -f $pipelineError)
    }
}
catch {
    $runFailed = $true
    $launcherError = $_.Exception.Message
    Write-Warning ('Phase 6 launcher stopped: {0}' -f $launcherError)
}
finally {
    try {
        if ($pipelineStarted) {
            $producerProcesses = @(Get-Phase6ProducerProcesses)
            if ($producerProcesses.Count -gt 0) {
                Write-Host "`nThe Spark pipeline has stopped. Stop the producer window with Ctrl+C; waiting before verification..." -ForegroundColor Yellow
                while (Test-Phase6ProducerRunning) {
                    Start-Sleep -Seconds 2
                }
            }

            # A disconnected docker exec client does not prove the Linux driver stopped.
            & .\streaming\scripts\stop_phase6_pipeline.ps1
            Write-Host "`nRunning final Phase 6 verification (Delta layers, ML scores, alert transport, and REST candle parity)..." -ForegroundColor Cyan
            try {
                & .\streaming\scripts\verify_phase6_pipeline.ps1 -RecoveryMinutes $RecoveryMinutes
                if ($LASTEXITCODE -ne 0) {
                    $verificationFailed = $true
                    Write-Warning 'Final Phase 6 verifier returned a non-zero exit code.'
                }
                else {
                    Write-Host 'PHASE6_6_5_TO_6_11_ACCEPTANCE_PASSED' -ForegroundColor Green
                }
            }
            catch {
                $verificationFailed = $true
                $verificationError = $_.Exception.Message
                Write-Warning ('Final Phase 6 verification failed: {0}' -f $verificationError)
            }
        }
    }
    finally {
        Pop-Location
    }
}

if ($runFailed -or $verificationFailed) {
    throw 'PHASE6_END_TO_END_VERIFICATION_FAILED'
}
