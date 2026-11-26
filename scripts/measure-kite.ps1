param(
    [ValidateSet('Protocol', 'Loopback', 'Endurance')]
    [string]$Workload = 'Protocol',
    [ValidateRange(1, 7200)]
    [int]$EnduranceSeconds = 1800,
    [ValidatePattern('^[a-zA-Z0-9-]+$')]
    [string]$RunLabel = $Workload
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $root
try {
    $artifacts = & cargo test --locked --offline --release --lib --no-run --message-format=json
    if ($LASTEXITCODE -ne 0) { throw 'Release test build failed' }
    $test = $artifacts | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object {
        $_.reason -eq 'compiler-artifact' -and $_.target.name -eq 'parity_db' -and $_.profile.test
    } | Select-Object -Last 1
    if (-not $test.executable) { throw 'Release test executable not found' }

    $output = New-Item -ItemType Directory -Force -Path (Join-Path $root 'target/phase-2b')
    $report = Join-Path $output.FullName "$RunLabel.log"
    $errorLog = Join-Path $output.FullName "$RunLabel.stderr.log"
    $summary = Join-Path $output.FullName "$RunLabel-process.json"
    $progress = Join-Path $output.FullName "$RunLabel-memory.csv"
    $lookup = switch ($Workload) {
        'Protocol' { 'kite_protocol_workload' }
        'Loopback' { 'kite_loopback_workload' }
        'Endurance' { 'kite_endurance' }
    }
    $previousDuration = $env:PARITY_KITE_ENDURANCE_SECONDS
    $env:PARITY_KITE_ENDURANCE_SECONDS = [string]$EnduranceSeconds
    try {
        $timer = [System.Diagnostics.Stopwatch]::StartNew()
        $launch = @{
            FilePath = $test.executable
            ArgumentList = @("market_data::kite::tests::$lookup", '--ignored', '--exact', '--nocapture')
            RedirectStandardOutput = $report
            RedirectStandardError = $errorLog
            PassThru = $true
            WindowStyle = 'Hidden'
        }
        $worker = Start-Process @launch
        # Acquire the native process handle before a fast test can exit.
        $null = $worker.Handle
        $progressWriter = [IO.StreamWriter]::new($progress, $false)
        $progressWriter.AutoFlush = $true
        $progressWriter.WriteLine('seconds,working_set_bytes,handles')
        $memory = [System.Collections.Generic.List[object]]::new()
        $peak = 0L
        $cpu = 0.0
        $sampleMs = if ($Workload -eq 'Endurance') { 1000 } else { 10 }
        try {
            while (-not $worker.HasExited) {
                $worker.Refresh()
                try {
                    $peak = [Math]::Max($peak, $worker.PeakWorkingSet64)
                    $cpu = $worker.TotalProcessorTime.TotalSeconds
                    $sample = [pscustomobject]@{
                        seconds = [Math]::Round($timer.Elapsed.TotalSeconds, 3)
                        working_set_bytes = $worker.WorkingSet64
                        handles = $worker.HandleCount
                    }
                    $memory.Add($sample)
                    $progressWriter.WriteLine(('{0},{1},{2}' -f $sample.seconds,$sample.working_set_bytes,$sample.handles))
                } catch [System.InvalidOperationException] {
                    break
                }
                Start-Sleep -Milliseconds $sampleMs
            }
        } finally {
            $progressWriter.Dispose()
        }
        $worker.WaitForExit()
        $elapsed = $timer.Elapsed.TotalSeconds
        $exitCode = $worker.GetType().GetProperty('ExitCode').GetValue($worker)
        [pscustomobject]@{
            process_wall_seconds = $elapsed
            sampled_cpu_seconds = $cpu
            process_peak_working_set_bytes = $peak
            exit_code = $exitCode
            samples = $memory
        } | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $summary -Encoding UTF8
        Get-Content -LiteralPath $report
        if ($exitCode -ne 0) {
            Get-Content -LiteralPath $errorLog
            throw "Workload failed with exit code $exitCode"
        }
    } finally {
        $env:PARITY_KITE_ENDURANCE_SECONDS = $previousDuration
    }
} finally {
    Pop-Location
}
