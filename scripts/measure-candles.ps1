param(
    [ValidateSet('kernels','traffic','operations','endurance','catalog')]
    [string] $Workload = 'traffic',
    [ValidateRange(1,7200)]
    [int] $EnduranceSeconds = 120,
    [ValidatePattern('^[a-zA-Z0-9-]+$')]
    [string] $Label = $Workload
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$oldDuration = $env:PARITY_ANALYTICS_ENDURANCE_SECONDS
Push-Location -LiteralPath $root
try {
    $argsForCargo = @('test','--locked','--offline','--release','--no-run','--message-format=json')
    if ($Workload -eq 'catalog') {
        $argsForCargo += '--lib'
        $target = 'parity_db'
        $name = 'runtime::tests::candle_catalog_workload'
    } else {
        $argsForCargo += @('--test','analytics_bench')
        $target = 'analytics_bench'
        $name = $Workload
    }
    $artifacts = & cargo @argsForCargo
    if ($LASTEXITCODE -ne 0) {
        $artifacts | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object {
            $_.reason -eq 'compiler-message' -and $_.message.level -eq 'error'
        } | ForEach-Object { Write-Output $_.message.rendered }
        throw 'Release benchmark build failed'
    }
    $test = $artifacts | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object {
        $_.reason -eq 'compiler-artifact' -and $_.target.name -eq $target -and $_.profile.test
    } | Select-Object -Last 1
    if (-not $test.executable) { throw 'Benchmark executable missing' }
    $out = (New-Item -ItemType Directory -Force (Join-Path $root 'target/phase-2c')).FullName
    # Run a private copy so Windows does not lock Cargo's linked artifact.
    $image = Join-Path $out ('runner-' + [Guid]::NewGuid().ToString('N') + '.exe')
    Copy-Item -LiteralPath $test.executable -Destination $image
    $stdout = Join-Path $out "$Label.log"
    $stderr = Join-Path $out "$Label.stderr.log"
    $env:PARITY_ANALYTICS_ENDURANCE_SECONDS = [string]$EnduranceSeconds
    $launch = @{
        FilePath = $image
        ArgumentList = @($name,'--ignored','--exact','--nocapture')
        WindowStyle = 'Hidden'
        PassThru = $true
        RedirectStandardOutput = $stdout
        RedirectStandardError = $stderr
    }
    $watch = [Diagnostics.Stopwatch]::StartNew()
    $worker = Start-Process @launch
    $null = $worker.Handle
    $peak = 0L
    $cpu = 0.0
    $samples = 0
    $csv = [IO.StreamWriter]::new((Join-Path $out "$Label-memory.csv"),$false)
    $csv.AutoFlush = $true
    $csv.WriteLine('seconds,working_set_bytes,private_bytes,handles')
    try {
        while (-not $worker.HasExited) {
            $worker.Refresh()
            try {
                $peak = [Math]::Max($peak,$worker.PeakWorkingSet64)
                $cpu = $worker.TotalProcessorTime.TotalSeconds
                $elapsed = $watch.Elapsed.TotalSeconds.ToString('F3',[Globalization.CultureInfo]::InvariantCulture)
                $csv.WriteLine("$elapsed,$($worker.WorkingSet64),$($worker.PrivateMemorySize64),$($worker.HandleCount)")
                $samples++
            } catch [System.InvalidOperationException] {
                break
            }
            Start-Sleep -Milliseconds $(if ($Workload -eq 'endurance'){1000}else{25})
        }
    } finally { $csv.Dispose() }
    $worker.WaitForExit()
    $code = $worker.GetType().GetProperty('ExitCode').GetValue($worker)
    @{
        exit_code = $code
        elapsed_seconds = $watch.Elapsed.TotalSeconds
        cpu_seconds = $cpu
        peak_working_set_bytes = $peak
        samples = $samples
    } | ConvertTo-Json | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $out "$Label-process.json")
    Get-Content -LiteralPath $stdout
    if ($code -ne 0) { Get-Content -LiteralPath $stderr; throw "Benchmark failed with code $code" }
} finally {
    if ($image -and (Test-Path -LiteralPath $image -PathType Leaf) -and (-not $worker -or $worker.HasExited)) {
        Remove-Item -LiteralPath $image
    }
    $env:PARITY_ANALYTICS_ENDURANCE_SECONDS = $oldDuration
    Pop-Location
}
