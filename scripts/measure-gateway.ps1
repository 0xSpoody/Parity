param(
    [Parameter(Mandatory)] [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Name,
    [ValidateRange(1,90000)] [int] $TimeoutSeconds = 180,
    [ValidateRange(100,60000)] [int] $SampleMilliseconds = 250,
    [Parameter(Mandatory)] [string[]] $Workload,
    [string] $Binary,
    [string] $LogDirectory
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
if (!$Binary) { $Binary = Join-Path $repo 'target/release/parity-gateway.exe' }
$binary = (Resolve-Path -LiteralPath $Binary).Path
$logs = if ($LogDirectory) { $LogDirectory } else { Join-Path $repo 'target/phase-2d' }
New-Item -ItemType Directory -Force $logs | Out-Null
if (@('jsonl', 'stderr.log', 'resources.json') | Where-Object { Test-Path -LiteralPath (Join-Path $logs "$Name.$_") }) {
    $Name = "$Name-$([DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffffffZ'))"
    Write-Output "Saving this attempt as $Name"
}
$out = Join-Path $logs "$Name.jsonl"
$err = Join-Path $logs "$Name.stderr.log"
$stats = Join-Path $logs "$Name.resources.json"
$previousRss = New-Object System.Collections.Generic.List[object]
$timer = [Diagnostics.Stopwatch]::StartNew()
$process = Start-Process -FilePath $binary -ArgumentList $Workload -PassThru -WindowStyle Hidden -RedirectStandardOutput $out -RedirectStandardError $err
# Keep the process handle alive so .NET can read exit status after redirection.
$null = $process.Handle
$peakRss = 0
$highPrivate = 0
$lastCpu = 0
$expired = $false
try {
    do {
        try {
            $process.Refresh()
            $rss = $process.WorkingSet64
            $peakRss = [Math]::Max($peakRss, $process.PeakWorkingSet64)
            $privateBytes = $process.PrivateMemorySize64
            $highPrivate = [Math]::Max($highPrivate, $privateBytes)
            if (!$process.HasExited) {
                $lastCpu = $process.TotalProcessorTime.TotalSeconds
                if ($previousRss.Count -lt 20000) {
                    $previousRss.Add(@{ seconds = $timer.Elapsed.TotalSeconds; rss = $rss; private_bytes = $privateBytes; handles = $process.HandleCount; threads = $process.Threads.Count; cpu_seconds = $lastCpu })
                }
            }
        } catch {
            if (!$process.HasExited) { throw }
        }
        if ($timer.Elapsed.TotalSeconds -ge $TimeoutSeconds -and !$process.HasExited) {
            $expired = $true
            $process.Kill()
        }
        if (!$process.HasExited) { Start-Sleep -Milliseconds $SampleMilliseconds }
    } until ($process.HasExited)
    $process.WaitForExit()
    try { $lastCpu = $process.TotalProcessorTime.TotalSeconds } catch {}
    $elapsed = $timer.Elapsed.TotalSeconds
    [ordered]@{
        name = $Name
        workload = $Workload
        exit_code = $process.ExitCode
        timeout = $expired
        seconds = $elapsed
        cpu_sample_seconds = $lastCpu
        cpu_average_logical_cores = $lastCpu / $elapsed
        peak_working_set_bytes = $peakRss
        peak_sampled_private_bytes = $highPrivate
        samples = $previousRss
    } | ConvertTo-Json -Depth 4 | Set-Content -Encoding Ascii $stats
    if ($process.ExitCode -ne 0) { throw "$Name exited $($process.ExitCode). See $err" }
} finally {
    if (!$process.HasExited) { $process.Kill() }
    $process.Dispose()
}
