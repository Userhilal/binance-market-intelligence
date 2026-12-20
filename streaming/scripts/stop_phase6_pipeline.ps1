param([ValidateRange(1,600)] [int]$WaitSeconds = 180)
$ErrorActionPreference='Stop'
Push-Location (Split-Path -Parent (Split-Path -Parent $PSScriptRoot))
try {
    docker compose exec -T spark python streaming/scripts/request_phase6_stop.py --wait-seconds $WaitSeconds
    if($LASTEXITCODE -ne 0){throw 'Phase 6 stopped state not confirmed; checkpoints remain untouched.'}
} finally {Pop-Location}
