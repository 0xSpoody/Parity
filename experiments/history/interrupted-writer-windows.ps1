param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label,
    [Parameter(Mandatory)] [string] $Binary
)
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run=Join-Path $repo "target/phase-3r/$Candidate-$Label"
$logs=Join-Path $repo "target/phase-3r/interrupted-$Candidate-$Label"
$launcher=Join-Path $PSScriptRoot 'run-windows.ps1'
$verifier=(Resolve-Path -LiteralPath $Binary).Path
$toolRoot=(Resolve-Path -LiteralPath $Tools).Path
if (Test-Path -LiteralPath $logs) { throw 'This fault case already has an evidence directory' }
New-Item -ItemType Directory $logs | Out-Null

function Count-Rows {
    $out=& $verifier count $Candidate
    if ($LASTEXITCODE) { throw 'Cannot count fixture observations' }
    [int64]($out | ConvertFrom-Json).observation_count
}

$started=$false
$client=$null
try {
    & $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Restart
    $started=$true
    $env:PARITY_HISTORY_LAB_PASSWORD=Get-Content -LiteralPath (Join-Path $run 'lab-key')
    $port=if($Candidate -eq 'quest'){58812}else{55430}
    $deadline=[DateTime]::UtcNow.AddSeconds(20)
    while (!(Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue)) {
        if ([DateTime]::UtcNow -ge $deadline) { throw 'The isolated listener did not become ready' }
        Start-Sleep -Milliseconds 250
    }
    $original=Count-Rows
    if ($original -ne 2048) { throw 'This test expects the unmodified smoke dataset' }
    $request=@('append',$Candidate,'--start','2048','--rows','4000','--batch','100','--rate','1000','--checkpoint-every','100')
    $ackLog=Join-Path $logs 'interrupted-ack.jsonl'
    $launchArgs=@{WindowStyle='Hidden';PassThru=$true;FilePath=$verifier;ArgumentList=$request;
        RedirectStandardOutput=$ackLog;RedirectStandardError=(Join-Path $logs 'interrupted.stderr.log')}
    $client=Start-Process @launchArgs
    $null=$client.Handle
    Start-Sleep -Milliseconds 1350
    if ($client.HasExited) { throw 'The ingestion process exited before fault injection' }
    $client.Kill()
    if (!$client.WaitForExit(5000)) { throw 'The interrupted ingestion process did not terminate' }
    $ack=0
    foreach($line in Get-Content -LiteralPath $ackLog) {
        try { $receipt=$line | ConvertFrom-Json; $ack=[math]::Max($ack,[int]$receipt.acknowledged_inputs) } catch {}
    }
    if (!$ack) { throw 'This attempt did not record an acknowledged prefix' }
    $visible=0
    $deadline=[DateTime]::UtcNow.AddSeconds(10)
    do {
        $visible=(Count-Rows)-$original
        if ($visible -ge $ack) {break}
        Start-Sleep -Milliseconds 200
    } while ([DateTime]::UtcNow -lt $deadline)
    [ordered]@{stage='client_interruption';acknowledged_prefix=$ack;visible_prefix=$visible;offered=4000} |
        ConvertTo-Json -Compress
    if ($visible -lt $ack -or $visible -ge 4000) { throw 'The expected partial recoverable prefix was not found' }
    & $verifier @request
    if ($LASTEXITCODE) { throw 'Replay failed' }
    & $verifier verify $Candidate --observations 6048 --candles 2800
    if ($LASTEXITCODE) { throw 'Recovered dataset differed from the oracle' }
} finally {
    if ($client -and !$client.HasExited) { $client.Kill() }
    if ($started) { & $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Stop }
    Remove-Item Env:\PARITY_HISTORY_LAB_PASSWORD -ErrorAction SilentlyContinue
}
