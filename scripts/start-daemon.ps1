param(
    [Parameter(Mandatory = $true)][datetime]$End,
    [switch]$Reset
)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) { throw 'Run uv sync first.' }
$dataDirectory = Join-Path $projectRoot 'data'
New-Item -ItemType Directory -Path $dataDirectory -Force | Out-Null
$arguments = @('-u', '-m', 'stock_ingest.daemon', '--config', ('"' + (Join-Path $projectRoot 'config.json') + '"'),
               'run', '--end', $End.ToString('yyyy-MM-dd'))
if ($Reset) { $arguments += '--reset' }
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
$daemonProcess = Start-Process -FilePath $pythonPath -ArgumentList $arguments `
    -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput (Join-Path $dataDirectory "daemon-$stamp.stdout.log") `
    -RedirectStandardError (Join-Path $dataDirectory "daemon-$stamp.stderr.log")
Write-Output "Watchdog launched (launcher PID $($daemonProcess.Id)); verify with: .venv\Scripts\python.exe -m stock_ingest.daemon status"
