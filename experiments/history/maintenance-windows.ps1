param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label,
    [Parameter(Mandatory)] [string] $Binary
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run = Join-Path $repo "target/phase-3r/$Candidate-$Label"
$launch = Join-Path $PSScriptRoot 'run-windows.ps1'
$toolRoot = (Resolve-Path -LiteralPath $Tools).Path
$verifier = (Resolve-Path -LiteralPath $Binary).Path

function QuestSql([string] $Sql) {
    $token = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("parity_history:$env:PARITY_HISTORY_LAB_PASSWORD"))
    Invoke-RestMethod ("http://127.0.0.1:59000/exec?query=" + [uri]::EscapeDataString($Sql)) -Headers @{Authorization="Basic $token"} -TimeoutSec 5
}

function PostgresSql([string] $Sql) {
    $ErrorActionPreference = 'Continue'
    & "$toolRoot/bin/psql.exe" -h 127.0.0.1 -p 55430 -U parity_history -d parity_history_restore -X -At -v ON_ERROR_STOP=1 -c $Sql
    if ($LASTEXITCODE) { throw 'Maintenance query failed' }
}

& $launch -Candidate $Candidate -Tools $toolRoot -Label $Label -Restart
try {
    $env:PARITY_HISTORY_LAB_PASSWORD=Get-Content -LiteralPath (Join-Path $run 'lab-key')
    $timer=[Diagnostics.Stopwatch]::StartNew()
    if ($Candidate -eq 'quest') {
        $deadline=[DateTime]::UtcNow.AddSeconds(25)
        do {
            try {
                $check=QuestSql "select isParquet,diskSize from table_partitions('history_candles') where name = '2005-01'"
                if ($check.count -eq 1) { break }
            } catch {
                if ([DateTime]::UtcNow -ge $deadline) { throw }
            }
            if ([DateTime]::UtcNow -ge $deadline) { throw 'Could not find the fixture partition' }
            Start-Sleep -Milliseconds 200
        } while ($true)
        $before=[int64]$check.dataset[0][1]
        $timer.Restart()
        QuestSql "ALTER TABLE history_candles CONVERT PARTITION TO PARQUET LIST '2005-01'" | Out-Null
        do {
            $check=QuestSql "select isParquet,diskSize from table_partitions('history_candles') where name = '2005-01'"
            if ($check.count -eq 1 -and $check.dataset[0][0]) { break }
            if ($timer.Elapsed.TotalSeconds -gt 30) { throw 'Parquet conversion did not become visible' }
            Start-Sleep -Milliseconds 200
        } while ($true)
        $after=[int64]$check.dataset[0][1]
    } else {
        $env:PARITY_HISTORY_LAB_RESTORED='1'
        $env:PGPASSWORD=$env:PARITY_HISTORY_LAB_PASSWORD
        $chunk=PostgresSql 'SELECT tableoid::regclass::text FROM history_candles WHERE id=15 AND rev=1'
        if ($chunk -notmatch '^_timescaledb_internal\._hyper_[0-9]+_[0-9]+_chunk$') { throw 'Unexpected chunk identity' }
        $before=[int64](PostgresSql "SELECT pg_total_relation_size('$chunk')")
        PostgresSql "ALTER TABLE history_candles SET (timescaledb.enable_columnstore = true, timescaledb.segmentby='series', timescaledb.orderby='ts DESC, id DESC, rev DESC')" | Out-Null
        $timer.Restart()
        PostgresSql "CALL convert_to_columnstore('$chunk')" | Out-Null
        $after=[int64](PostgresSql "SELECT after_compression_total_bytes FROM chunk_compression_stats('history_candles') WHERE chunk_name = split_part('$chunk','.',2)")
    }
    [ordered]@{stage='single_old_partition';candidate=$Candidate;seconds=$timer.Elapsed.TotalSeconds;bytes_before=$before;bytes_after=$after} | ConvertTo-Json -Compress
    & $verifier verify $Candidate --observations 2048 --candles 2800
    if ($LASTEXITCODE) { throw 'Oracle failed after conversion' }
    & $verifier amend-probe $Candidate
    if ($LASTEXITCODE) { throw 'Correction oracle failed' }
} finally {
    & $launch -Candidate $Candidate -Tools $toolRoot -Label $Label -Stop
    Remove-Item Env:\PGPASSWORD,Env:\PARITY_HISTORY_LAB_PASSWORD,Env:\PARITY_HISTORY_LAB_RESTORED -ErrorAction SilentlyContinue
}
