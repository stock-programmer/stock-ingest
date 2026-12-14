param(
    [ValidateRange(1, 65535)][int]$Port = 8765,
    [switch]$NoBrowser
)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).ProviderPath
# Compare a stable project identifier without putting the local path in /api/health.
$hash = [Security.Cryptography.SHA256]::Create()
try {
    $pathBytes = [Text.Encoding]::UTF8.GetBytes($projectRoot.TrimEnd('\', '/').ToLowerInvariant())
    $projectId = [BitConverter]::ToString($hash.ComputeHash($pathBytes)).Replace('-', '').ToLowerInvariant()
}
finally { $hash.Dispose() }
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
$monitorUrl = "http://127.0.0.1:$Port"

function Get-MonitorHealth {
    try { Invoke-RestMethod -Uri "$monitorUrl/api/health" -TimeoutSec 2 }
    catch { $null }
}

$health = Get-MonitorHealth
if ($health -and ($health.service -ne 'stock-ingest-monitor' -or $health.root_id -ne $projectId)) {
    throw "Port $Port is used by another service or project. Choose -Port with a different number."
}
if (-not $health) {
    if (-not (Test-Path -LiteralPath $pythonPath)) {
        throw 'Python environment missing. Run uv sync in the project directory first.'
    }
    $logDirectory = Join-Path $projectRoot 'data'
    New-Item -ItemType Directory -Path $logDirectory -Force | Out-Null
    $arguments = @('-u', '-m', 'stock_ingest.monitor', '--root', ('"' + $projectRoot + '"'), '--port', $Port)
    $monitorProcess = Start-Process -FilePath $pythonPath -ArgumentList $arguments `
        -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $logDirectory 'monitor.stdout.log') `
        -RedirectStandardError (Join-Path $logDirectory 'monitor.stderr.log')
    for ($attempt = 0; $attempt -lt 15; $attempt++) {
        Start-Sleep -Milliseconds 300
        $health = Get-MonitorHealth
        if ($health) { break }
        if ($monitorProcess.HasExited) { break }
    }
    if (-not $health -or $health.service -ne 'stock-ingest-monitor' -or $health.root_id -ne $projectId) {
        throw "Monitor did not start. Check data/monitor.stderr.log, or choose a different -Port."
    }
}
Write-Output $monitorUrl
if (-not $NoBrowser) { Start-Process $monitorUrl }
