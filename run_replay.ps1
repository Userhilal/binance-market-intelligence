param(
    [ValidatePattern('^[a-z0-9-]{1,32}$')]
    [string]$RunId = (Get-Date -Format 'yyyyMMdd-HHmmss'),
    [ValidateSet('All','Prepare','Process','Verify')]
    [string]$Step = 'All'
)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    $py = '.\.venv\Scripts\python.exe'
    $inputTopic = "binance.audit.trades.$RunId"
    $outputTopic = "binance.audit.alerts.$RunId"
    $root = "/home/jovyan/lakehouse/replay/$RunId"
    $tables = @('--bronze-path', "$root/bronze", '--silver-path', "$root/silver",
        '--gold-candles-path', "$root/candles", '--gold-scores-path', "$root/scores",
        '--gold-alerts-path', "$root/alerts", '--kafka-bootstrap-servers', 'kafka:19092',
        '--alert-topic', $outputTopic)
    Write-Host "Replay $RunId in $root"
    if ($Step -in 'All','Prepare') {
        & $py ingestion/batch/download_replay.py
        if ($LASTEXITCODE) { throw 'Trade archive verification failed' }
        foreach ($topic in $inputTopic,$outputTopic) {
            # Refuse to mix new input with an earlier replay.
            docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
                --create --topic $topic --partitions 2 --replication-factor 1
            if ($LASTEXITCODE) { throw 'Cannot create clean audit topics. Use a new RunId.' }
        }
        & $py streaming/producer/replay_binance_vision.py --archive-dir data/raw/replay `
            --date 2026-08-16 --start 08:20 --minutes 95 --kafka-bootstrap 127.0.0.1:9092 --topic $inputTopic
        if ($LASTEXITCODE) { throw 'Replay publication failed' }
    }
    if ($Step -in 'All','Process') {
        docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh `
            streaming/spark/03_run_phase6_pipeline.py @tables --input-topic $inputTopic `
            --bronze-checkpoint "$root/checkpoints/bronze" --silver-checkpoint "$root/checkpoints/silver" `
            --gold-checkpoint "$root/checkpoints/gold" --starting-offsets earliest --available-now `
            --data-origin historical_replay
        if ($LASTEXITCODE) { throw 'Replay processing failed' }
    }
    if ($Step -in 'All','Verify') {
        docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh `
            streaming/spark/04_verify_phase6_pipeline.py @tables
        if ($LASTEXITCODE) { throw 'Delta or Kafka verification failed' }
        docker compose run --rm --no-deps -T spark bash scripts/spark_batch.sh `
            streaming/spark/05_compare_exchange_candles.py --date 2026-08-16 --monthly `
            --archive-dir /home/jovyan/work/data/raw/binance/spot/klines/1m/monthly --gold-candles-path "$root/candles"
        if ($LASTEXITCODE) { throw 'Official candle comparison failed' }
    }
} finally {
    Pop-Location
}
