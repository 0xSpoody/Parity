param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [ValidateSet('pg187','native-restore')] [string] $Label
)
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run=Join-Path $repo "target/phase-3r/$Candidate-$Label"
$launcher=Join-Path $PSScriptRoot 'run-windows.ps1'
$toolRoot=(Resolve-Path -LiteralPath $Tools).Path
if (($Candidate -eq 'quest') -ne ($Label -eq 'native-restore')) { throw 'Use only the isolated restored smoke instance' }

function Query([string] $Sql) {
    if ($Candidate -eq 'timescale') {
        $ErrorActionPreference='Continue'
        & "$toolRoot/bin/psql.exe" -h 127.0.0.1 -p 55430 -U parity_history -d parity_history_restore -X -At -v ON_ERROR_STOP=1 -c $Sql
        if ($LASTEXITCODE) { throw 'Retention SQL failed' }
    } else {
        $authorization=[Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("parity_history:$env:PGPASSWORD"))
        $reply=Invoke-RestMethod ("http://127.0.0.1:59000/exec?query="+[uri]::EscapeDataString($Sql)) -Headers @{Authorization="Basic $authorization"} -TimeoutSec 6
        if($reply.dataset.Count){$reply.dataset[0][0]}
    }
}

& $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Restart
try {
    $env:PGPASSWORD=Get-Content -LiteralPath (Join-Path $run 'lab-key')
    $deadline=[DateTime]::UtcNow.AddSeconds(20)
    for (;;) {
        try {
            $before=[int64](Query 'SELECT count(*) FROM history_candles')
            if ($before -eq 3201) { break }
        }
        catch { if ([DateTime]::UtcNow -ge $deadline) { throw }; Start-Sleep -Milliseconds 250 }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Expected 3201 candle records after recovery, saw $before" }
        Start-Sleep -Milliseconds 200
    }
    $control='SELECT detail FROM history_candles WHERE id=1407 AND rev=1'
    $retained=Query $control
    if(!$retained){throw 'Expected a later candle before retention'}
    $timer=[Diagnostics.Stopwatch]::StartNew()
    if ($Candidate -eq 'timescale') {
        Query "SELECT drop_chunks('history_candles', older_than => TIMESTAMPTZ '2006-01-01T00:00:00Z')" | Out-Null
    } else {
        Query "ALTER TABLE history_candles DROP PARTITION WHERE ts < '2006-01-01'" | Out-Null
    }
    for (;;) {
        $after=[int64](Query 'SELECT count(*) FROM history_candles')
        if ($after -lt $before) {break}
        if ($timer.Elapsed.TotalSeconds -gt 15){throw 'Partition removal not visible'}
        Start-Sleep -Milliseconds 200
    }
    $removed=[int64](Query 'SELECT count(*) FROM history_candles WHERE id=15')
    if ($removed -or (Query $control) -ne $retained) { throw 'Retention output differed from its scoped oracle' }
    [ordered]@{stage='retention';candidate=$Candidate;seconds=$timer.Elapsed.TotalSeconds;before=$before;after=$after;revisions_removed=$before-$after;verified=$true} |
        ConvertTo-Json -Compress
} finally {
    & $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Stop
    Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue
}
