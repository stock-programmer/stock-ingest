param(
    [string]$PgBin = $env:STOCK_PG_BIN,
    [string]$DataDir = $env:STOCK_PG_DATA_DIR,
    [string]$HealthCheckId = [Guid]::NewGuid().ToString()
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($PgBin) -or [string]::IsNullOrWhiteSpace($DataDir)) {
    throw 'Specify -PgBin and -DataDir or set STOCK_PG_BIN and STOCK_PG_DATA_DIR.'
}
$PgBin = (Resolve-Path -LiteralPath $PgBin).ProviderPath
$DataDir = (Resolve-Path -LiteralPath $DataDir).ProviderPath
. (Join-Path $PSScriptRoot 'hidden-process.ps1')
$pgCtl = Join-Path $PgBin 'pg_ctl.exe'
if (-not (Test-Path -LiteralPath $pgCtl -PathType Leaf) -or -not (Test-Path -LiteralPath $DataDir -PathType Container)) {
    throw 'Existing PostgreSQL installation/data directory not found. Specify -PgBin and -DataDir.'
}
$projectRoot = Split-Path $PSScriptRoot -Parent
$runtimeDir = Join-Path $projectRoot 'data'
New-Item -ItemType Directory -Force -Path $runtimeDir | Out-Null
$stdoutPath = Join-Path $runtimeDir 'pgctl-status.stdout.log'
$stderrPath = Join-Path $runtimeDir 'pgctl-status.stderr.log'
$statusProcess = Invoke-HiddenChildProcess -FilePath $pgCtl -Arguments ('status -D "' + $DataDir + '"') `
    -WorkingDirectory $runtimeDir -StandardOutputPath $stdoutPath -StandardErrorPath $stderrPath -TimeoutMilliseconds 15000
if ($statusProcess.LogErrors.Count) { Write-Warning ($statusProcess.LogErrors -join '; ') }
if ($statusProcess.ExitCode -eq 0) {
    Write-Output 'PostgreSQL process is already running; checking SQL responsiveness.'
}
# pg_ctl documents 3 as "not running" and 4 as an inaccessible data directory.
# Unknown/null/error statuses must never trigger a speculative second server.
elseif ($statusProcess.ExitCode -ne 3) {
    throw "PostgreSQL status check failed with exit code $($statusProcess.ExitCode); inspect $stderrPath."
}
else {
    $serverLog = Join-Path (Split-Path $DataDir -Parent) 'postgresql.log'
    $stdoutPath = Join-Path $runtimeDir 'pgctl-start.stdout.log'
    $stderrPath = Join-Path $runtimeDir 'pgctl-start.stderr.log'
    $startProcess = Invoke-HiddenChildProcess -FilePath $pgCtl -Arguments ('start -D "' + $DataDir + '" -l "' + $serverLog + '" -w -t 30') `
        -WorkingDirectory $runtimeDir -StandardOutputPath $stdoutPath -StandardErrorPath $stderrPath -TimeoutMilliseconds 45000
    if ($startProcess.LogErrors.Count) { Write-Warning ($startProcess.LogErrors -join '; ') }
    # The helper waits for pg_ctl only, never for the server descendant.
    if ($startProcess.ExitCode -ne 0) {
        throw "PostgreSQL startup failed; inspect $stderrPath and $serverLog."
    }
}

# Process existence cannot detect a server that accepts TCP but stalls before
# login/SQL. Probe the configured collector database without restarting a live
# server. Killing a timed-out probe only terminates its Python client process.
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
$sourceDirectory = Join-Path $projectRoot 'src'
$configPath = Join-Path $projectRoot 'config.json'
$healthPath = Join-Path $runtimeDir 'postgres-health.json'
$healthArguments = '-m stock_ingest.pg_health --config "' + $configPath + '" --output "' + $healthPath +
    '" --check-id "' + $HealthCheckId + '" --connect-timeout 8 --query-timeout 8'
$healthTimer = [Diagnostics.Stopwatch]::StartNew()
try {
    $healthProcess = Invoke-HiddenChildProcess -FilePath $pythonPath -Arguments $healthArguments `
        -WorkingDirectory $sourceDirectory -StandardOutputPath (Join-Path $runtimeDir 'postgres-health.stdout.log') `
        -StandardErrorPath (Join-Path $runtimeDir 'postgres-health.stderr.log') -TimeoutMilliseconds 35000
}
catch {
    $failureKind = if ($_.Exception.Message -like 'Child process exceeded *') { 'probe_timeout' } else { 'probe_execution_error' }
    $failedHealth = @{ check_id = $HealthCheckId; checked_at = [DateTimeOffset]::UtcNow.ToString('o'); status = 'unhealthy';
        stage = 'probe'; failure_kind = $failureKind; error_type = 'ProbeProcessError'; sqlstate = $null;
        connect_ms = $null; query_ms = $null; total_ms = [Math]::Round($healthTimer.Elapsed.TotalMilliseconds, 1) }
    try { [IO.File]::WriteAllText($healthPath, ($failedHealth | ConvertTo-Json), [Text.UTF8Encoding]::new($false)) } catch {}
    throw "PostgreSQL process exists but its SQL probe could not finish ($failureKind). No server restart was attempted."
}
finally { $healthTimer.Stop() }
if ($healthProcess.LogErrors.Count) { Write-Warning ($healthProcess.LogErrors -join '; ') }
if ($healthProcess.ExitCode -ne 0) {
    throw "PostgreSQL process exists but its SQL health check failed (exit $($healthProcess.ExitCode)); inspect $healthPath. No server restart was attempted."
}
$health = Get-Content -LiteralPath $healthPath -Raw | ConvertFrom-Json
if ($health.check_id -ne $HealthCheckId -or $health.status -ne 'healthy') {
    throw 'PostgreSQL SQL health result is missing, stale or unhealthy. No server restart was attempted.'
}
Write-Output "PostgreSQL SQL health check passed (connect=$($health.connect_ms)ms; query=$($health.query_ms)ms)."
