param(
    [Parameter(Mandatory = $true)][datetime]$End,
    [string]$TaskName = 'StockIngestCollector'
)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$pythonPath = Join-Path $projectRoot '.venv\Scripts\pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) { throw 'Run uv sync first.' }
$endDate = $End.ToString('yyyy-MM-dd')
$arguments = '-m stock_ingest.daemon --config "' + (Join-Path $projectRoot 'config.json') + '" run --end ' + $endDate
$existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($existing -and @($existing.Actions | Where-Object {
    $_.Execute -eq $pythonPath -and $_.Arguments -like '*-m stock_ingest.daemon*'
}).Count -ne 1) { throw "Task $TaskName belongs to a different program; it was not changed." }
if ($existing -and $existing.State -eq 'Running') {
    if ($existing.Actions[0].Arguments -ne $arguments) {
        throw 'A watchdog task with a different collection scope is running.'
    }
    Write-Output "Watchdog task already running: $TaskName"
    return
}
$userId = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $pythonPath -Argument $arguments -WorkingDirectory $projectRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $userId
# Some Windows installations do not restart a force-terminated action via
# RestartOnFailure. Repeating the same task also checks watchdog liveness.
# IgnoreNew plus the daemon lock prevents overlapping watchdogs/collectors.
$healthTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) `
    -RepetitionInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -Priority 5 `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$task = New-ScheduledTask -Action $action -Trigger @($trigger, $healthTrigger) -Principal $principal -Settings $settings `
    -Description 'Resume the fixed A-share collection scope after process failures; retain PostgreSQL checkpoints.'
Register-ScheduledTask -TaskName $TaskName -InputObject $task -Force | Out-Null
Start-ScheduledTask -TaskName $TaskName
Get-ScheduledTask -TaskName $TaskName | Select-Object TaskName, State
