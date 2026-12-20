param(
    [ValidateSet('Install','Start','Live','StopLive','Demo','Stop','Resume','Verify','Status','Consolidate')]
    [string]$Action = 'Status',
    [string]$ProjectName,
    [ValidateRange(10000,65000)] [int]$PortBase = 19090,
    [ValidateRange(180,3600)] [int]$Seconds = 600,
    [string]$Package
)
$ErrorActionPreference='Stop'
Push-Location $PSScriptRoot
try {
    $python=Join-Path $PSScriptRoot '.venv/Scripts/python.exe'
    if($Action -eq 'Install') {
        if(-not(Test-Path $python)) { & py -3.12 -m venv .venv; if($LASTEXITCODE -ne 0){throw 'Python 3.12 is required: install it from python.org and retry.'} }
        & $python -c "import sys; assert sys.version_info[:2]==(3,12), 'Release host requires Python 3.12'; print(sys.version)"
        if($LASTEXITCODE -ne 0){throw 'The existing venv has the wrong Python version; preserved without replacement.'}
        & $python -m pip install --disable-pip-version-check -r delivery/locks/windows-py312.txt
        if($LASTEXITCODE -ne 0){throw 'Pinned host dependency installation failed.'}
        & $python -m pip check
        if($LASTEXITCODE -ne 0){throw 'Host dependency conflicts.'}
    }
    if(-not(Test-Path $python)){throw 'Run .\delivery.ps1 -Action Install first.'}
    $cli=@('delivery/manage.py',$Action,'--seconds',[string]$Seconds)
    if($PSBoundParameters.ContainsKey('ProjectName')){$cli+=@('--project',$ProjectName)}
    if($PSBoundParameters.ContainsKey('PortBase')){$cli+=@('--port-base',[string]$PortBase)}
    if($Package){$cli+=@('--package',$Package)}
    & $python @cli
    exit $LASTEXITCODE
} finally {Pop-Location}
