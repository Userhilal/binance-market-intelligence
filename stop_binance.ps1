# Stop the Binance platform without losing data. Deletes nothing: containers and volumes stay.
param([ValidateRange(30,1800)] [int]$DrainSeconds = 300)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    $topic = "binance.trades.realtime.v1"
    function Stop-HostProcess([string]$Name, [string]$Pattern) {
        Get-CimInstance Win32_Process -Filter "Name='$Name'" | Where-Object CommandLine -match $Pattern |
            ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    }
    # Offsets still to be stored in Bronze, from the last committed Spark checkpoint.
    function Get-Pending {
        $end = @{}
        docker exec binance-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $topic |
            ForEach-Object { $p = $_.Split(":"); $end[$p[1]] = [long]$p[2] }
        $committed = docker exec binance-spark-1 bash -c 'cd /home/jovyan/lakehouse/checkpoints/binance_trades_realtime_v3 && tail -1 offsets/$(ls commits | sort -n | tail -1)'
        $done = ($committed | ConvertFrom-Json).$topic
        $pending = 0
        foreach ($partition in $end.Keys) { $pending += $end[$partition] - [long]$done.$partition }
        $pending
    }
    function Stop-InSpark([string]$Script) {
        docker exec binance-spark-1 bash -c "pkill -TERM -f '^/usr/lib/jvm/.*$Script'; for i in `$(seq 1 60); do pgrep -f '^/usr/lib/jvm/.*$Script' >/dev/null || exit 0; sleep 1; done; exit 1"
        if ($LASTEXITCODE -ne 0) { throw "$Script is still running; nothing else was stopped." }
        Write-Host "OK  $Script stopped"
    }

    Stop-HostProcess "python.exe" "binance_trade_producer"
    Write-Host "OK  producer stopped"

    # Kafka keeps 24 h only, so everything received must reach Bronze before a long stop.
    $limit = (Get-Date).AddSeconds($DrainSeconds)
    while (($pending = Get-Pending) -gt 0) {
        if ((Get-Date) -gt $limit) { throw "$pending trades are still waiting in Kafka. Spark is left running; check logs/spark-pipeline.log and retry." }
        Write-Host "    $pending trades still to store"
        Start-Sleep -Seconds 5
    }
    Write-Host "OK  every received trade is stored in Bronze"

    Stop-HostProcess "powershell.exe" "-File publish_superset\.ps1"
    Stop-HostProcess "powershell.exe" "-File run_phase789\.ps1 -Step Watch"
    Stop-InSpark "live_refresh"
    Stop-InSpark "03_run_phase6_pipeline"

    $names = @(docker ps --format "{{.Names}}" | Where-Object { $_ -match "^(binance-superset-|grafana-|binance-spark-1$|binance-kafka-1$)" })
    # Kafka last, with time to flush its logs.
    foreach ($name in (@($names | Where-Object { $_ -ne "binance-kafka-1" }) + "binance-kafka-1")) {
        docker stop -t 60 $name | Out-Null
        Write-Host "OK  $name stopped"
    }
    docker volume ls --format "{{.Name}}" | Where-Object { $_ -match "^(binance_|binance-superset_)" } | ForEach-Object { Write-Host "kept volume $_" }
    Write-Host "Binance is stopped. Docker Desktop can now be closed."
}
finally { Pop-Location }
