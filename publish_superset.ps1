# Copy each new dashboard snapshot (real Delta results) into Superset's PostgreSQL table.
param(
    [ValidateRange(15,3600)] [int]$PauseSeconds = 30,
    [switch]$Once
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    $Snapshot = "monitoring/snapshot.json"
    $Python = ".venv/Scripts/python.exe"
    $Compose = @("compose", "--env-file", "monitoring/superset/.env", "-f", "monitoring/superset/compose.yml")
    $published = $null
    while ($true) {
        $stamp = (Get-Item $Snapshot).LastWriteTimeUtc
        if ($stamp -ne $published) {
            & $Python monitoring/superset/market.py export $Snapshot monitoring/superset/output/market.csv
            $ok = $LASTEXITCODE -eq 0
            if ($ok) {
                # publish.sql replaces the rows in one transaction, so a failure keeps the previous ones.
                & docker @Compose exec -T market-db psql -q -U binance_admin -d binance -f /scripts/publish.sql
                $ok = $LASTEXITCODE -eq 0
            }
            if ($ok) { $published = $stamp; Write-Host "SUPERSET_PUBLISHED $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))" }
            elseif ($Once) { throw "Superset publication failed." }
            else { Write-Host "SUPERSET_PUBLISH_RETRY" }
        }
        if ($Once) { break }
        Start-Sleep -Seconds $PauseSeconds
    }
}
finally { Pop-Location }
