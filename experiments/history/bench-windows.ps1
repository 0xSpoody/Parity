param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [string] $Binary,
    [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label = 'bench1',
    [ValidateRange(2048,10000000)] [int] $Observations = 1000000,
    [ValidateRange(2800,200000)] [int] $Candles = 56000,
    [ValidateRange(100,5000)] [int] $Batch = 1000,
    [ValidateRange(1000,500000)] [int] $Rate = 100000
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$evidence = Join-Path $repo "target/phase-3r/bench-$Candidate-$Label"
if (Test-Path -LiteralPath $evidence) { throw 'Use a fresh benchmark label' }
New-Item -ItemType Directory $evidence | Out-Null
$launch = Join-Path $PSScriptRoot 'run-windows.ps1'
$binaryPath = (Resolve-Path -LiteralPath $Binary).Path
$run = Join-Path $repo "target/phase-3r/$Candidate-$Label"
$port = if ($Candidate -eq 'quest') { 59000 } else { 55430 }

function Start-Workload([string] $Trial, [string[]] $Options) {
    Start-Process -FilePath $binaryPath -ArgumentList $Options -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $evidence "$Trial.jsonl") `
        -RedirectStandardError (Join-Path $evidence "$Trial.stderr.log")
}

function Watch-Workload([Diagnostics.Process] $Process, [string] $Trial, [int] $TimeoutSeconds=300) {
    $null = $Process.Handle
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $samples = New-Object System.Collections.Generic.List[object]
    do {
        $Process.Refresh()
        $sample = Get-Process -Id $serverID -ErrorAction SilentlyContinue
        if ($sample) {
            $samples.Add([ordered]@{elapsed_seconds=$clock.Elapsed.TotalSeconds;server_cpu_seconds=$sample.CPU;
                server_working_set_bytes=$sample.WorkingSet64;server_private_bytes=$sample.PrivateMemorySize64;
                client_cpu_seconds=$Process.CPU;client_working_set_bytes=$Process.WorkingSet64})
        }
        if (!$Process.HasExited) {
            if ($clock.Elapsed.TotalSeconds -gt $TimeoutSeconds) { $Process.Kill(); break }
            Start-Sleep -Milliseconds 500
        }
    } until ($Process.HasExited)
    $Process.WaitForExit()
    [ordered]@{trial=$Trial;exit_code=$Process.ExitCode;elapsed_seconds=$clock.Elapsed.TotalSeconds;samples=$samples} |
        ConvertTo-Json -Depth 5 | Set-Content -Encoding Ascii (Join-Path $evidence "$Trial.resources.json")
    if ($Process.ExitCode) { throw "$Candidate $Trial exited $($Process.ExitCode)" }
}

$writer = $null
$started = $false
try {
    & $launch -Candidate $Candidate -Label $Label -Tools $Tools *> (Join-Path $evidence 'startup.log')
    $started = $true
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        $listener = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($listener) { break }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'The isolated listener did not start' }
        Start-Sleep -Milliseconds 250
    } while ($true)
    $serverID = $listener.OwningProcess
    $env:PARITY_HISTORY_LAB_PASSWORD=Get-Content -LiteralPath (Join-Path $run 'lab-key')
    Watch-Workload (Start-Workload 'init' @('init',$Candidate)) 'init'
    Watch-Workload (Start-Workload 'load' @('load',$Candidate,'--observations',"$Observations",'--candles',"$Candles",'--batch',"$Batch",'--rate',"$Rate")) 'load' 1200
    Watch-Workload (Start-Workload 'verify' @('verify',$Candidate,'--observations',"$Observations",'--candles',"$Candles")) 'verify' 1200
    foreach ($n in 100,500,1000,5000,10000,100000) {
        $lane = if ($n -gt 1000 -and $Candles -gt 42000) { '14' } else { '1' }
        $repeats = if ($n -gt 10000) { '3' } else { '40' }
        Watch-Workload (Start-Workload "chart-$n" @('read',$Candidate,'--count',"$n",'--series',$lane,'--samples',$repeats)) "chart-$n"
    }
    foreach ($repetition in 1,2) {
        $case = "paired-chart-$repetition"
        Watch-Workload (Start-Workload $case @('read',$Candidate,'--count','1000','--series','1','--samples','100','--readers','10')) $case
    }
    # A rate-controlled append runs while all ten readers issue chart requests.
    $writer=Start-Workload 'concurrent-writer' @('append',$Candidate,'--start',"$Observations",'--rows','20000','--batch',"$Batch",'--rate','2000')
    Watch-Workload (Start-Workload 'concurrent-chart' @('read',$Candidate,'--count','1000','--series','1','--samples','160','--readers','10')) 'concurrent-chart'
    Watch-Workload $writer 'concurrent-writer'
    $resulting=$Observations+20000
    Watch-Workload (Start-Workload 'verify-after-churn' @('verify',$Candidate,'--observations',"$resulting",'--candles',"$Candles")) 'verify-after-churn' 1200
    $data = if ($Candidate -eq 'quest') {'db'} else {'data'}
    [ordered]@{candidate=$Candidate;native_bytes=(Get-ChildItem (Join-Path $run $data) -File -Recurse -Force |
        Measure-Object -Property Length -Sum).Sum;run_directory=$run} |
        ConvertTo-Json -Compress | Set-Content -Encoding Ascii (Join-Path $evidence 'storage.json')
} finally {
    if ($writer -and !$writer.HasExited) { $writer.Kill() }
    if ($started) { & $launch -Candidate $Candidate -Label $Label -Tools $Tools -Stop }
    Remove-Item Env:\PARITY_HISTORY_LAB_PASSWORD -ErrorAction SilentlyContinue
}
