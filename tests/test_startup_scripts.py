"""Exercise Windows task installation without registering or starting real tasks."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows Task Scheduler scripts")
ROOT = Path(__file__).resolve().parents[1]


def install_with_fake_scheduler(tmp_path: Path, mode: str = "success", no_start: bool = False):
    project = tmp_path / "project with spaces"
    (project / "scripts").mkdir(parents=True)
    (project / ".venv" / "Scripts").mkdir(parents=True)
    (project / ".venv" / "Scripts" / "pythonw.exe").touch()
    (project / "config.json").write_text("{}")
    for name in ("install-startup-tasks.ps1", "watch-postgres.ps1", "start-postgres.ps1", "hidden-process.ps1"):
        shutil.copyfile(ROOT / "scripts" / name, project / "scripts" / name)
    pg_bin = tmp_path / "postgres bin"
    pg_bin.mkdir()
    (pg_bin / "pg_ctl.exe").touch()
    pg_data = tmp_path / "postgres data"
    pg_data.mkdir()
    harness = tmp_path / "task-harness.ps1"
    harness.write_text(r'''
param([string]$Project, [string]$PgBin, [string]$DataDir, [string]$Mode, [switch]$NoStart)
$ErrorActionPreference = 'Stop'
Import-Module ScheduledTasks
$global:fakeTasks = @{}
$global:fakeRegistered = @()
$global:fakeStarted = @()
$global:fakeDefinitions = @()
function Get-ScheduledTask {
    [CmdletBinding()]param([string]$TaskName, [string]$TaskPath)
    if ($TaskName) { return $global:fakeTasks[$TaskName] }
    return @($global:fakeTasks.Values)
}
function Register-ScheduledTask {
    [CmdletBinding()]param([string]$TaskName, [string]$TaskPath, $InputObject, [switch]$Force)
    $global:fakeRegistered += $TaskName
    $global:fakeDefinitions += [pscustomobject]@{
        name = $TaskName; execute = $InputObject.Actions[0].Execute
        arguments = $InputObject.Actions[0].Arguments
        working_directory = $InputObject.Actions[0].WorkingDirectory
        intervals = @($InputObject.Triggers | ForEach-Object { $_.Repetition.Interval } | Where-Object { $_ })
        logons = @($InputObject.Triggers | Where-Object { $_.CimClass.CimClassName -eq 'MSFT_TaskLogonTrigger' }).Count
        execution_limit = $InputObject.Settings.ExecutionTimeLimit
        start_available = $InputObject.Settings.StartWhenAvailable
        battery_disallow = $InputObject.Settings.DisallowStartIfOnBatteries
        battery_stop = $InputObject.Settings.StopIfGoingOnBatteries
    }
    $principal = $InputObject.Principal
    if ($Mode -eq 'missing_xml_elevated_cim') { $principal = [pscustomobject]@{ RunLevel = 1 } }
    $global:fakeTasks[$TaskName] = [pscustomobject]@{ TaskName = $TaskName; State = 'Ready'; Actions = $InputObject.Actions; Settings = $InputObject.Settings; Principal = $principal }
}
function Export-ScheduledTask {
    [CmdletBinding()]param([string]$TaskName, [string]$TaskPath)
    $action = $global:fakeTasks[$TaskName].Actions[0]
    $command = [Security.SecurityElement]::Escape($action.Execute)
    $arguments = [Security.SecurityElement]::Escape($action.Arguments)
    $directory = [Security.SecurityElement]::Escape($action.WorkingDirectory)
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $limit = if ($Mode -eq 'bad_persisted_xml') { 'PT1H' } else { 'PT0S' }
    $runLevelXml = if ($Mode -in @('missing_xml_default_cim', 'missing_xml_elevated_cim')) { '' } elseif ($Mode -eq 'elevated_xml') { '<RunLevel>HighestAvailable</RunLevel>' } else { '<RunLevel>LeastPrivilege</RunLevel>' }
    return "<Task xmlns='http://schemas.microsoft.com/windows/2004/02/mit/task'><Triggers><LogonTrigger><Enabled>true</Enabled><UserId>$sid</UserId></LogonTrigger><TimeTrigger><Repetition><Interval>PT1M</Interval></Repetition></TimeTrigger></Triggers><Principals><Principal><UserId>$sid</UserId><LogonType>InteractiveToken</LogonType>$runLevelXml</Principal></Principals><Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy><ExecutionTimeLimit>$limit</ExecutionTimeLimit><Enabled>true</Enabled></Settings><Actions><Exec><Command>$command</Command><Arguments>$arguments</Arguments><WorkingDirectory>$directory</WorkingDirectory></Exec></Actions></Task>"
}
function Start-ScheduledTask {
    [CmdletBinding()]param([string]$TaskName, [string]$TaskPath)
    $global:fakeStarted += $TaskName
}
if ($Mode -eq 'foreign') {
    $global:fakeTasks.StockIngestMonitor = [pscustomobject]@{ TaskName='StockIngestMonitor'; State='Ready'; Actions=@([pscustomobject]@{ Execute=(Join-Path $Project 'foreign.exe'); Arguments=''; WorkingDirectory=$Project }) }
}
if ($Mode -eq 'missing_helper') { Remove-Item -LiteralPath (Join-Path $Project 'scripts\hidden-process.ps1') }
if ($Mode -eq 'legacy_running' -or $Mode -eq 'legacy_stopped') {
    $global:fakeTasks.StockIngestCollector = [pscustomobject]@{
        TaskName='StockIngestCollector'; State=$(if ($Mode -eq 'legacy_running') {'Running'} else {'Ready'})
        Actions=@([pscustomobject]@{ Execute=(Join-Path $Project '.venv\Scripts\pythonw.exe'); Arguments=('-m stock_ingest.daemon --config "' + (Join-Path $Project 'config.json') + '" run --end 2026-09-30'); WorkingDirectory=$Project })
    }
}
$failure = $null
try {
    $null = & (Join-Path $Project 'scripts\install-startup-tasks.ps1') -PgBin $PgBin -DataDir $DataDir -NoStart:$NoStart
    if ($Mode -eq 'twice') { $null = & (Join-Path $Project 'scripts\install-startup-tasks.ps1') -PgBin $PgBin -DataDir $DataDir -NoStart:$NoStart }
}
catch { $failure = $_.Exception.Message + ' ' + $_.ScriptStackTrace }
[pscustomobject]@{ error=$failure; registered=@($global:fakeRegistered); started=@($global:fakeStarted); definitions=@($global:fakeDefinitions); persisted=@(Get-ChildItem -LiteralPath (Join-Path $Project 'data\tasks') -Filter '*.xml' -ErrorAction SilentlyContinue | ForEach-Object Name) } | ConvertTo-Json -Depth 8 -Compress
''', encoding="utf-8")
    args = ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", str(harness),
            "-Project", str(project), "-PgBin", str(pg_bin), "-DataDir", str(pg_data), "-Mode", mode]
    if no_start:
        args.append("-NoStart")
    result = subprocess.run(args, capture_output=True, text=True, timeout=45)
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout.strip().splitlines()[-1])


def test_installs_and_checks_all_three_tasks_with_absolute_actions(tmp_path):
    result = install_with_fake_scheduler(tmp_path)
    assert result["error"] is None
    assert result["registered"] == result["started"] == ["StockIngestPostgreSQL", "StockIngestMonitor", "StockIngestCollector"]
    assert len(result["persisted"]) == 3
    postgres, monitor, collector = result["definitions"]
    assert "watch-postgres.ps1" in postgres["arguments"]
    assert "-WindowStyle Hidden" in postgres["arguments"]
    assert 'stock_ingest.monitor --root "' in monitor["arguments"]
    assert monitor["arguments"].endswith("--port 8765")
    assert collector["arguments"].endswith("run --follow-latest")
    for task in result["definitions"]:
        assert task["intervals"] == ["PT1M"]
        assert task["logons"] == 1
        assert task["execution_limit"] == "PT0S"
        assert task["start_available"] is True
        assert task["battery_disallow"] is task["battery_stop"] is False


@pytest.mark.parametrize("mode", ["foreign", "legacy_running", "missing_helper"])
def test_preflight_refuses_foreign_or_running_scope_before_any_mutation(tmp_path, mode):
    result = install_with_fake_scheduler(tmp_path, mode)
    assert result["error"]
    assert result["registered"] == result["started"] == []


def test_persisted_xml_mismatch_blocks_startup(tmp_path):
    result = install_with_fake_scheduler(tmp_path, "bad_persisted_xml")
    assert "Persisted scheduled task verification failed" in result["error"]
    assert result["started"] == []


def test_stopped_legacy_task_can_be_migrated_without_starting(tmp_path):
    result = install_with_fake_scheduler(tmp_path, "legacy_stopped", no_start=True)
    assert result["error"] is None
    assert len(result["registered"]) == 3
    assert result["started"] == []


def test_reinstall_recognizes_own_tasks(tmp_path):
    result = install_with_fake_scheduler(tmp_path, "twice", no_start=True)
    assert result["error"] is None
    assert len(result["registered"]) == 6
    assert len(result["persisted"]) == 3


def test_omitted_default_xml_run_level_uses_saved_limited_principal(tmp_path):
    result = install_with_fake_scheduler(tmp_path, "missing_xml_default_cim")
    assert result["error"] is None
    assert len(result["started"]) == 3
    assert len(result["persisted"]) == 3


@pytest.mark.parametrize("mode", ["elevated_xml", "missing_xml_elevated_cim"])
def test_elevated_run_level_in_either_xml_or_saved_principal_is_rejected(tmp_path, mode):
    result = install_with_fake_scheduler(tmp_path, mode)
    assert "Persisted scheduled task verification failed" in result["error"]
    assert result["started"] == []


@pytest.mark.parametrize("exit_code", [0, 3, 7])
def test_hidden_child_keeps_exit_code_and_drains_both_streams_on_windows_powershell(tmp_path, exit_code):
    worker = tmp_path / "fake child.py"
    worker.write_text("import sys\nprint('stdout-marker')\nprint('stderr-marker', file=sys.stderr)\nsys.exit(int(sys.argv[1]))\n")
    harness = tmp_path / "child-harness.ps1"
    harness.write_text(r'''
param([string]$Helper, [string]$Python, [string]$Worker, [int]$Code, [string]$OutputDir)
$ErrorActionPreference = 'Stop'
. $Helper
$result = Invoke-HiddenChildProcess -FilePath $Python -Arguments ('"' + $Worker + '" ' + $Code) `
    -WorkingDirectory $OutputDir -StandardOutputPath (Join-Path $OutputDir 'stdout.txt') `
    -StandardErrorPath (Join-Path $OutputDir 'stderr.txt') -TimeoutMilliseconds 10000
[pscustomobject]@{ exit_code=$result.ExitCode; powershell_major=$PSVersionTable.PSVersion.Major } | ConvertTo-Json -Compress
''', encoding="utf-8")
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", str(harness),
                             "-Helper", str(ROOT / "scripts" / "hidden-process.ps1"), "-Python", sys.executable,
                             "-Worker", str(worker), "-Code", str(exit_code), "-OutputDir", str(tmp_path)],
                            text=True, capture_output=True, timeout=20)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"exit_code": exit_code, "powershell_major": 5}
    assert (tmp_path / "stdout.txt").read_text().strip() == "stdout-marker"
    assert (tmp_path / "stderr.txt").read_text().strip() == "stderr-marker"


@pytest.mark.parametrize("status_code,health_mode,expected_commands,succeeds", [
    ("0", "healthy", ["status", "health"], True),
    ("3", "healthy", ["status", "start", "health"], True),
    ("4", "healthy", ["status"], False),
    ("1", "healthy", ["status"], False),
    ("null", "healthy", ["status"], False),
    ("0", "unhealthy", ["status", "health"], False),
    ("0", "stale", ["status", "health"], False),
    ("0", "timeout", ["status", "health"], False),
])
def test_postgres_only_starts_after_explicit_not_running_status(tmp_path, status_code, health_mode, expected_commands, succeeds):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copyfile(ROOT / "scripts" / "start-postgres.ps1", scripts / "start-postgres.ps1")
    (scripts / "hidden-process.ps1").write_text(r'''
function Invoke-HiddenChildProcess {
    param([string]$FilePath, [string]$Arguments, [string]$WorkingDirectory,
          [string]$StandardOutputPath, [string]$StandardErrorPath, [int]$TimeoutMilliseconds)
    $operation = $Arguments.Split(' ')[0]
    if ($operation -eq '-m') { $operation = 'health' }
    Add-Content -LiteralPath $env:TEST_PG_COMMANDS -Value $operation
    if ($operation -eq 'health') {
        if ($TimeoutMilliseconds -ne 35000) { throw 'Probe must have a hard process timeout.' }
        if ($env:TEST_PG_HEALTH -eq 'timeout') { throw 'Child process exceeded 35000 milliseconds: fake-python.exe' }
        $healthPath = [regex]::Match($Arguments, '--output "([^"]+)"').Groups[1].Value
        $checkId = [regex]::Match($Arguments, '--check-id "([^"]+)"').Groups[1].Value
        $status = if ($env:TEST_PG_HEALTH -eq 'unhealthy') { 'unhealthy' } else { 'healthy' }
        if ($env:TEST_PG_HEALTH -eq 'stale') { $checkId = 'previous-check' }
        @{check_id=$checkId; status=$status; connect_ms=1; query_ms=1} | ConvertTo-Json | Set-Content -LiteralPath $healthPath
        return [pscustomobject]@{ ExitCode=$(if ($status -eq 'healthy') {0} else {1}); LogErrors=@() }
    }
    if ($operation -eq 'start') { return [pscustomobject]@{ ExitCode=0 } }
    $code = if ($env:TEST_PG_STATUS -eq 'null') { $null } else { [int]$env:TEST_PG_STATUS }
    return [pscustomobject]@{ ExitCode=$code }
}
''', encoding="utf-8")
    pg_bin = tmp_path / "fake pg bin"
    pg_bin.mkdir()
    (pg_bin / "pg_ctl.exe").touch()
    pg_data = tmp_path / "fake pg data"
    pg_data.mkdir()
    calls = tmp_path / "commands.txt"
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File",
                             str(scripts / "start-postgres.ps1"), "-PgBin", str(pg_bin), "-DataDir", str(pg_data)],
                            text=True, capture_output=True, timeout=20,
                            env={**os.environ, "TEST_PG_COMMANDS": str(calls), "TEST_PG_STATUS": status_code,
                                 "TEST_PG_HEALTH": health_mode})
    assert (result.returncode == 0) is succeeds
    assert calls.read_text().splitlines() == expected_commands
    if health_mode == "timeout":
        health = json.loads((tmp_path / "data" / "postgres-health.json").read_text())
        assert health["status"] == "unhealthy"
        assert health["failure_kind"] == "probe_timeout"


@pytest.mark.parametrize("name", ["start-postgres.ps1", "watch-postgres.ps1", "install-startup-tasks.ps1"])
def test_postgres_paths_are_required_before_any_side_effects(tmp_path, name):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copyfile(ROOT / "scripts" / name, scripts / name)
    env = {k: v for k, v in os.environ.items() if k.upper() not in {"STOCK_PG_BIN", "STOCK_PG_DATA_DIR"}}
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                             "-File", str(scripts / name)], text=True, capture_output=True, timeout=20, env=env)
    assert result.returncode != 0
    assert "STOCK_PG_BIN" in result.stderr and "STOCK_PG_DATA_DIR" in result.stderr
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("same_project", [True, False])
def test_monitor_project_id_without_disclosing_path(tmp_path, same_project):
    project = tmp_path / "Test Project"
    scripts = project / "scripts"
    scripts.mkdir(parents=True)
    shutil.copyfile(ROOT / "scripts" / "open-monitor.ps1", scripts / "open-monitor.ps1")
    harness = tmp_path / "monitor-harness.ps1"
    harness.write_text(r'''
param([string]$Script, [string]$Id)
$ErrorActionPreference = 'Stop'
function Invoke-RestMethod { return @{service='stock-ingest-monitor'; root_id=$Id} }
function Start-Process { throw 'No processes should start.' }
& $Script -NoBrowser
''', encoding="utf-8")
    root = project if same_project else tmp_path
    root_id = hashlib.sha256(str(root.resolve()).lower().encode("utf-8")).hexdigest()
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                             "-File", str(harness), "-Script", str(scripts / "open-monitor.ps1"), "-Id", root_id],
                            text=True, capture_output=True, timeout=20)
    assert (result.returncode == 0) is same_project
    if same_project:
        assert result.stdout.strip() == "http://127.0.0.1:8765"
    else:
        assert "another service or project" in result.stderr


@pytest.mark.parametrize("mode,expected_sql", [("healthy", True), ("unhealthy", False), ("stale", None)])
def test_postgres_watcher_reports_current_sql_health_without_reusing_stale_record(tmp_path, mode, expected_sql):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copyfile(ROOT / "scripts" / "watch-postgres.ps1", scripts / "watch-postgres.ps1")
    (scripts / "hidden-process.ps1").write_text(r'''
function Invoke-HiddenChildProcess {
    param([string]$FilePath, [string]$Arguments, [string]$WorkingDirectory,
          [string]$StandardOutputPath, [string]$StandardErrorPath, [int]$TimeoutMilliseconds)
    $checkId = [regex]::Match($Arguments, '-HealthCheckId "([^"]+)"').Groups[1].Value
    if ($env:TEST_HEALTH_MODE -eq 'stale') { $checkId = 'previous-check' }
    $status = if ($env:TEST_HEALTH_MODE -eq 'unhealthy') { 'unhealthy' } else { 'healthy' }
    @{check_id=$checkId; status=$status; failure_kind='query_timeout'; connect_ms=1; query_ms=8000} |
        ConvertTo-Json | Set-Content -LiteralPath (Join-Path $WorkingDirectory 'data\postgres-health.json')
    return [pscustomobject]@{ ExitCode=$(if ($status -eq 'healthy') {0} else {1}); LogErrors=@() }
}
function Start-Sleep { param($Seconds); throw 'Test finished after one iteration.' }
''', encoding="utf-8")
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                             "-File", str(scripts / "watch-postgres.ps1")], text=True, capture_output=True,
                            timeout=20, env={**os.environ, "TEST_HEALTH_MODE": mode,
                                             "STOCK_PG_BIN": str(scripts), "STOCK_PG_DATA_DIR": str(tmp_path)})
    assert result.returncode != 0
    state = json.loads((tmp_path / "data" / "postgres-watch.json").read_text())
    assert state["status"] == ("running" if mode == "healthy" else "unhealthy")
    assert state["sql_healthy"] is expected_sql
    assert state["process_running"] is (None if mode == "stale" else True)


@pytest.mark.parametrize("exit_code", [0, 7])
def test_locked_diagnostic_file_preserves_child_exit_code(tmp_path, exit_code):
    worker = tmp_path / "fake child.py"
    worker.write_text("import sys\nprint('output')\nprint('error', file=sys.stderr)\nsys.exit(int(sys.argv[1]))\n")
    harness = tmp_path / "locked-log-harness.ps1"
    harness.write_text(r'''
param([string]$Helper, [string]$Python, [string]$Worker, [int]$Code, [string]$OutputDir)
$ErrorActionPreference = 'Stop'
. $Helper
$stdoutPath = Join-Path $OutputDir 'locked-stdout.txt'
$stderrPath = Join-Path $OutputDir 'stderr.txt'
$heldLog = [IO.File]::Open($stdoutPath, [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
try {
    $result = Invoke-HiddenChildProcess -FilePath $Python -Arguments ('"' + $Worker + '" ' + $Code) `
        -WorkingDirectory $OutputDir -StandardOutputPath $stdoutPath -StandardErrorPath $stderrPath -TimeoutMilliseconds 10000
    [pscustomobject]@{ exit_code=$result.ExitCode; errors=@($result.LogErrors) } | ConvertTo-Json -Compress
}
finally { $heldLog.Dispose() }
''', encoding="utf-8")
    result = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", str(harness),
                             "-Helper", str(ROOT / "scripts" / "hidden-process.ps1"), "-Python", sys.executable,
                             "-Worker", str(worker), "-Code", str(exit_code), "-OutputDir", str(tmp_path)],
                            text=True, capture_output=True, timeout=20)
    assert result.returncode == 0, result.stderr
    record = json.loads(result.stdout)
    assert record["exit_code"] == exit_code
    assert len(record["errors"]) == 1
    assert "locked-stdout.txt" in record["errors"][0]
    assert (tmp_path / "stderr.txt").read_text().strip() == "error"
