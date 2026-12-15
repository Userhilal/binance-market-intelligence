$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

function Invoke-Docker {
    param([string[]]$Arguments, [string]$Label)
    $previous = $ErrorActionPreference
    try {
        # Docker Compose can emit normal progress text on stderr. In Windows
        # PowerShell 5.1 that must not be mistaken for a failed native command.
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
    Write-Host 'Creating/checking Phase 6 Kafka topics...' -ForegroundColor Cyan

    Invoke-Docker -Arguments @(
        'compose','exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh',
        '--bootstrap-server','localhost:9092','--create','--if-not-exists',
        '--topic','binance.trades.realtime.v1','--partitions','2','--replication-factor','1'
    ) -Label 'Create/check Binance trades topic'

    Invoke-Docker -Arguments @(
        'compose','exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh',
        '--bootstrap-server','localhost:9092','--create','--if-not-exists',
        '--topic','binance.anomalies.realtime.v1','--partitions','2','--replication-factor','1'
    ) -Label 'Create/check Binance anomaly alerts topic'

    Invoke-Docker -Arguments @(
        'compose','exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh',
        '--bootstrap-server','localhost:9092','--list'
    ) -Label 'List Kafka topics'
}
finally {
    Pop-Location
}
