param(
    [string]$PgBin = $env:STOCK_PG_BIN,
    [string]$DataDir = $env:STOCK_PG_DATA_DIR,
    [ValidateRange(15, 3600)][int]$CheckIntervalSeconds = 60
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($PgBin) -or [string]::IsNullOrWhiteSpace($DataDir)) {
    throw 'Specify -PgBin and -DataDir or set STOCK_PG_BIN and STOCK_PG_DATA_DIR.'
}
$PgBin = (Resolve-Path -LiteralPath $PgBin).ProviderPath
$DataDir = (Resolve-Path -LiteralPath $DataDir).ProviderPath
. (Join-Path $PSScriptRoot 'hidden-process.ps1')
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$runtimeDirectory = Join-Path $projectRoot 'data'
New-Item -ItemType Directory -Force -Path $runtimeDirectory | Out-Null
$startScript = Join-Path $PSScriptRoot 'start-postgres.ps1'
$powershellPath = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
# Keep the PostgreSQL task action alive. PostgreSQL belongs to this independent
# task's process tree, never to a collector task that its watchdog may terminate.
# Only pg_ctl's normal start/status operations touch the existing installation.
try {
    $watchLock = [IO.File]::Open((Join-Path $runtimeDirectory 'postgres-watch.lock'),
        [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
}
catch [IO.IOException] {
    Write-Output 'A PostgreSQL watcher is already running.'
    exit 0
}
$arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File "' +
    $startScript + '" -PgBin "' + $PgBin + '" -DataDir "' + $DataDir + '"'
$outputLog = Join-Path $runtimeDirectory 'postgres-start.stdout.log'
$errorLog = Join-Path $runtimeDirectory 'postgres-start.stderr.log'
try {
    while ($true) {
        $checkId = [Guid]::NewGuid().ToString()
        $state = @{ checked_at = [DateTimeOffset]::Now.ToString('o'); pid = $PID; status = 'checking'; error = $null; warning = $null; process_running = $null; sql_healthy = $null; health = $null }
        try {
            $checker = Invoke-HiddenChildProcess -FilePath $powershellPath -Arguments ($arguments + ' -HealthCheckId "' + $checkId + '"') `
                -WorkingDirectory $projectRoot -StandardOutputPath $outputLog -StandardErrorPath $errorLog `
                -TimeoutMilliseconds 150000
            if ($checker.LogErrors.Count) { $state.warning = $checker.LogErrors -join '; ' }
            $healthPath = Join-Path $runtimeDirectory 'postgres-health.json'
            if (Test-Path -LiteralPath $healthPath) {
                $health = Get-Content -LiteralPath $healthPath -Raw | ConvertFrom-Json
                if ($health.check_id -eq $checkId) {
                    $state.health = $health
                    $state.process_running = $true
                    $state.sql_healthy = $health.status -eq 'healthy'
                }
            }
            if ($checker.ExitCode -ne 0) { throw "PostgreSQL checker failed with exit code $($checker.ExitCode); inspect $errorLog." }
            if ($state.sql_healthy -ne $true) { throw 'Current SQL health result is missing or unhealthy.' }
            $state.status = 'running'
        }
        catch {
            $state.status = 'unhealthy'
            $state.error = $_.Exception.Message
            try { Add-Content -LiteralPath (Join-Path $runtimeDirectory 'postgres-watch.log') -Encoding UTF8 -Value ($state | ConvertTo-Json -Depth 5 -Compress) } catch {}
        }
        # A locked diagnostics file must never stop PostgreSQL supervision.
        try { [IO.File]::WriteAllText((Join-Path $runtimeDirectory 'postgres-watch.json'), ($state | ConvertTo-Json -Depth 5), [Text.UTF8Encoding]::new($false)) } catch {}
        Start-Sleep -Seconds $CheckIntervalSeconds
    }
}
finally { $watchLock.Dispose() }
