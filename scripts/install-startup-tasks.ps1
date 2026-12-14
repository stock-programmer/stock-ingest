param(
    [ValidatePattern('^[A-Za-z0-9_-]+$')][string]$CollectorTaskName = 'StockIngestCollector',
    [ValidatePattern('^[A-Za-z0-9_-]+$')][string]$PostgresTaskName = 'StockIngestPostgreSQL',
    [ValidatePattern('^[A-Za-z0-9_-]+$')][string]$MonitorTaskName = 'StockIngestMonitor',
    [ValidateRange(1, 65535)][int]$Port = 8765,
    [string]$PgBin = $env:STOCK_PG_BIN,
    [string]$DataDir = $env:STOCK_PG_DATA_DIR,
    [switch]$NoStart
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($PgBin) -or [string]::IsNullOrWhiteSpace($DataDir)) {
    throw 'Specify -PgBin and -DataDir or set STOCK_PG_BIN and STOCK_PG_DATA_DIR.'
}
$PgBin = (Resolve-Path -LiteralPath $PgBin).ProviderPath
$DataDir = (Resolve-Path -LiteralPath $DataDir).ProviderPath
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$pythonPath = Join-Path $projectRoot '.venv\Scripts\pythonw.exe'
$configPath = Join-Path $projectRoot 'config.json'
$watchScript = Join-Path $PSScriptRoot 'watch-postgres.ps1'
$powershellPath = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
foreach ($requiredFile in @($pythonPath, $configPath, $watchScript, (Join-Path $PSScriptRoot 'start-postgres.ps1'), (Join-Path $PSScriptRoot 'hidden-process.ps1'), (Join-Path $PgBin 'pg_ctl.exe'))) {
    if (-not (Test-Path -LiteralPath $requiredFile -PathType Leaf)) { throw "Required file not found: $requiredFile" }
}
if (-not (Test-Path -LiteralPath $DataDir -PathType Container)) { throw "Existing PostgreSQL data directory not found: $DataDir" }
if (@($CollectorTaskName, $PostgresTaskName, $MonitorTaskName | Select-Object -Unique).Count -ne 3) {
    throw 'Collector, PostgreSQL and monitor tasks must have different names.'
}
$userIdentity = [Security.Principal.WindowsIdentity]::GetCurrent()
$userId = $userIdentity.Name
$userSid = $userIdentity.User.Value
$definitions = @(
    [pscustomobject]@{
        Name = $PostgresTaskName; Execute = $powershellPath
        Arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File "' + $watchScript + '" -PgBin "' + $PgBin + '" -DataDir "' + $DataDir + '"'
        Description = 'Keep the existing local PostgreSQL instance available for the A-share collector; never initialize data.'
    },
    [pscustomobject]@{
        Name = $MonitorTaskName; Execute = $pythonPath
        Arguments = '-m stock_ingest.monitor --root "' + $projectRoot + '" --port ' + $Port
        Description = 'Serve the local A-share collection dashboard after Windows sign-in; do not open browser windows.'
    },
    [pscustomobject]@{
        Name = $CollectorTaskName; Execute = $pythonPath
        Arguments = '-m stock_ingest.daemon --config "' + $configPath + '" run --follow-latest'
        Description = 'Resume A-share collection and collect published daily increments after Windows sign-in.'
    }
)

# Preflight every name before any registration. A familiar task name alone is
# insufficient authority to replace another program's scheduled task.
foreach ($definition in $definitions) {
    $existing = Get-ScheduledTask -TaskName $definition.Name -TaskPath '\' -ErrorAction SilentlyContinue
    if (-not $existing) { continue }
    $actions = @($existing.Actions)
    $owned = $actions.Count -eq 1 -and $actions[0].Execute -eq $definition.Execute -and $actions[0].WorkingDirectory -eq $projectRoot
    if ($owned -and $definition.Name -eq $CollectorTaskName) {
        $owned = $actions[0].Arguments -match ('^-m stock_ingest\.daemon --config "' + [regex]::Escape($configPath) + '" run (--follow-latest|--end \d{4}-\d{2}-\d{2})( --reset)?$')
    }
    elseif ($owned -and $definition.Name -eq $MonitorTaskName) {
        $owned = $actions[0].Arguments -match ('^-m stock_ingest\.monitor --root "' + [regex]::Escape($projectRoot) + '" --port \d+$')
    }
    elseif ($owned) { $owned = $actions[0].Arguments -eq $definition.Arguments }
    if (-not $owned) { throw "Task $($definition.Name) belongs to a different program or configuration; it was not changed." }
    if ($existing.State -eq 'Running' -and $actions[0].Arguments -ne $definition.Arguments) {
        throw "Stop task $($definition.Name) before changing its running collection scope or port."
    }
}
# Do not leave a renamed, older fixed-scope collector scheduled alongside daily mode.
foreach ($other in @(Get-ScheduledTask -TaskPath '\' -ErrorAction SilentlyContinue)) {
    if ($other.TaskName -eq $CollectorTaskName) { continue }
    foreach ($action in @($other.Actions)) {
        if ($action.Execute -eq $pythonPath -and $action.Arguments -like '*-m stock_ingest.daemon*' -and
            $action.Arguments.Contains('"' + $configPath + '"') -and $other.Settings.Enabled -ne $false) {
            throw "Another collector task for this project exists: $($other.TaskName). Disable it before installation."
        }
    }
}

$auditDirectory = Join-Path $projectRoot 'data\tasks'
New-Item -ItemType Directory -Force -Path $auditDirectory | Out-Null
foreach ($definition in $definitions) {
    $action = New-ScheduledTaskAction -Execute $definition.Execute -Argument $definition.Arguments -WorkingDirectory $projectRoot
    $logonTrigger = New-ScheduledTaskTrigger -AtLogOn -User $userId
    $healthTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 1)
    $principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -Priority 5 `
        -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) `
        -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    $task = New-ScheduledTask -Action $action -Trigger @($logonTrigger, $healthTrigger) -Principal $principal -Settings $settings -Description $definition.Description
    Register-ScheduledTask -TaskName $definition.Name -TaskPath '\' -InputObject $task -Force | Out-Null

    # Read the persisted scheduler definition back, not merely Register's return.
    $saved = Get-ScheduledTask -TaskName $definition.Name -TaskPath '\' -ErrorAction Stop
    $savedXmlText = Export-ScheduledTask -TaskName $definition.Name -TaskPath '\' -ErrorAction Stop
    [xml]$savedXml = $savedXmlText
    $namespace = [Xml.XmlNamespaceManager]::new($savedXml.NameTable)
    $namespace.AddNamespace('t', 'http://schemas.microsoft.com/windows/2004/02/mit/task')
    $execNodes = $savedXml.SelectNodes('/t:Task/t:Actions/t:Exec', $namespace)
    $persistedPrincipal = $savedXml.SelectSingleNode('/t:Task/t:Principals/t:Principal', $namespace)
    $persistedLogon = $savedXml.SelectSingleNode('/t:Task/t:Triggers/t:LogonTrigger', $namespace)
    $persistedInterval = $savedXml.SelectSingleNode('/t:Task/t:Triggers/t:TimeTrigger/t:Repetition/t:Interval', $namespace)
    $persistedSettings = $savedXml.SelectSingleNode('/t:Task/t:Settings', $namespace)
    if (-not $saved -or $execNodes.Count -ne 1 -or $execNodes[0].Command -ne $definition.Execute -or
        $execNodes[0].Arguments -ne $definition.Arguments -or $execNodes[0].WorkingDirectory -ne $projectRoot -or
        -not $persistedLogon -or $persistedLogon.Enabled -eq 'false' -or
        $persistedLogon.UserId -notin @($userId, $userSid) -or
        -not $persistedInterval -or $persistedInterval.InnerText -ne 'PT1M' -or
        $persistedPrincipal.UserId -notin @($userId, $userSid) -or
        $persistedPrincipal.LogonType -ne 'InteractiveToken' -or
        $persistedPrincipal.RunLevel -notin @($null, '', 'LeastPrivilege') -or
        $saved.Principal.RunLevel -ne 0 -or
        $persistedSettings.MultipleInstancesPolicy -ne 'IgnoreNew' -or
        $persistedSettings.ExecutionTimeLimit -ne 'PT0S' -or $persistedSettings.Enabled -eq 'false') {
        throw "Persisted scheduled task verification failed: $($definition.Name). No tasks were started by this installer."
    }
    [IO.File]::WriteAllText((Join-Path $auditDirectory ($definition.Name + '.xml')), $savedXmlText, [Text.UTF8Encoding]::new($false))
}
if (-not $NoStart) {
    foreach ($definition in $definitions) { Start-ScheduledTask -TaskName $definition.Name -TaskPath '\' }
}
foreach ($definition in $definitions) {
    Get-ScheduledTask -TaskName $definition.Name -TaskPath '\' | Select-Object TaskName, State
}
Write-Output 'Verified Windows sign-in tasks for the current user. Definitions saved in data/tasks/.'
Write-Output 'These tasks run after this user signs in, including missed daily collection; they do not run while the computer is powered off.'
