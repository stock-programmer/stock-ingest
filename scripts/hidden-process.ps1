# Windows PowerShell 5.1's Start-Process with redirected streams can return a
# Process whose ExitCode remains null after WaitForExit. Own the .NET Process
# directly so its handle and exit status survive short-lived child processes.
function Invoke-HiddenChildProcess {
    param(
        [Parameter(Mandatory = $true)][string]$FilePath,
        [Parameter(Mandatory = $true)][string]$Arguments,
        [Parameter(Mandatory = $true)][string]$WorkingDirectory,
        [Parameter(Mandatory = $true)][string]$StandardOutputPath,
        [Parameter(Mandatory = $true)][string]$StandardErrorPath,
        [ValidateRange(1, 3600000)][int]$TimeoutMilliseconds = 90000
    )
    $info = [Diagnostics.ProcessStartInfo]::new()
    $info.FileName = $FilePath
    $info.Arguments = $Arguments
    $info.WorkingDirectory = $WorkingDirectory
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $child = [Diagnostics.Process]::new()
    $child.StartInfo = $info
    try {
        if (-not $child.Start()) { throw "Unable to start process: $FilePath" }
        # Drain both pipes while the child runs; neither pipe can deadlock it.
        $stdout = $child.StandardOutput.ReadToEndAsync()
        $stderr = $child.StandardError.ReadToEndAsync()
        if (-not $child.WaitForExit($TimeoutMilliseconds)) {
            try { $child.Kill() } catch {} # Only this child, never its descendants.
            throw "Child process exceeded $TimeoutMilliseconds milliseconds: $FilePath"
        }
        $exitCode = $child.ExitCode
        # Bound pipe draining too, in case a descendant inherited a stream.
        if (-not $stdout.Wait(5000) -or -not $stderr.Wait(5000)) {
            throw "Child exited but diagnostic streams did not close: $FilePath"
        }
        $logErrors = @()
        foreach ($diagnostic in @(
            @{ Path = $StandardOutputPath; Text = $stdout.Result },
            @{ Path = $StandardErrorPath; Text = $stderr.Result }
        )) {
            try { [IO.File]::WriteAllText($diagnostic.Path, $diagnostic.Text, [Text.UTF8Encoding]::new($false)) }
            catch { $logErrors += "Unable to write diagnostic log $($diagnostic.Path): $($_.Exception.Message)" }
        }
        # A locked diagnostic file cannot change a successfully checked process
        # into a failure or erase the actual exit status needed by its caller.
        return [pscustomobject]@{ ExitCode = $exitCode; LogErrors = @($logErrors) }
    }
    finally { $child.Dispose() }
}
