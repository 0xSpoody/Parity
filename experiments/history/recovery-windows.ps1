param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label,
    [Parameter(Mandatory)] [string] $Binary,
    [int] $Observations = 2048,
    [int] $Candles = 2800
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run = Join-Path $repo "target/phase-3r/$Candidate-$Label"
$launch = Join-Path $PSScriptRoot 'run-windows.ps1'
$toolRoot = (Resolve-Path -LiteralPath $Tools).Path
$verifier = (Resolve-Path -LiteralPath $Binary).Path

function Run([string] $Executable, [string[]] $Arguments) {
    $ErrorActionPreference = 'Continue'
    & $Executable @Arguments
    if ($LASTEXITCODE) { throw "$Executable exited with $LASTEXITCODE" }
}

function QuestSql([string] $Sql) {
    $basic = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("parity_history:$env:PARITY_HISTORY_LAB_PASSWORD"))
    $response = Invoke-RestMethod ("http://127.0.0.1:59000/exec?query=" + [uri]::EscapeDataString($Sql)) -Headers @{Authorization="Basic $basic"} -TimeoutSec 3
    if ($response.error) { throw $response.error }
    $response
}

function Measure-Step([string] $Stage,[scriptblock] $Action) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    & $Action
    [ordered]@{stage=$Stage;candidate=$Candidate;seconds=$timer.Elapsed.TotalSeconds} | ConvertTo-Json -Compress
}

$env:PARITY_HISTORY_LAB_PASSWORD = Get-Content -LiteralPath (Join-Path $run 'lab-key')
try {
    Measure-Step 'process_restart_after_ack' {
        & $launch -Candidate $Candidate -Tools $toolRoot -Label $Label -Stop -Immediate
        & $launch -Candidate $Candidate -Tools $toolRoot -Label $Label -Restart
        if ($Candidate -eq 'quest') {
            $deadline = [DateTime]::UtcNow.AddSeconds(25)
            do {
                try { QuestSql 'select 1' | Out-Null; break }
                catch { if ([DateTime]::UtcNow -ge $deadline) { throw }; Start-Sleep -Milliseconds 200 }
            } while ($true)
        }
        Run $verifier @('verify',$Candidate,'--observations',"$Observations",'--candles',"$Candles")
    }
    if ($Candidate -eq 'timescale') {
        $env:PGPASSWORD=$env:PARITY_HISTORY_LAB_PASSWORD
        $params = @('-h','127.0.0.1','-p','55430','-U','parity_history','-w')
        $stamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffffffZ')
        $backup = Join-Path $run "evaluation-$stamp.pgdump"
        Measure-Step 'backup' {
            Run "$toolRoot/bin/pg_dump.exe" ($params + @('-Fc','-d','postgres','-f',$backup))
            [ordered]@{backup_bytes=(Get-Item -LiteralPath $backup).Length} | ConvertTo-Json -Compress
        }
        Measure-Step 'restore_and_verify' {
            Run "$toolRoot/bin/createdb.exe" ($params + @('parity_history_restore'))
            $restore = $params + @('-X','-q','-v','ON_ERROR_STOP=1','-d','parity_history_restore')
            Run "$toolRoot/bin/psql.exe" ($restore + @('-c','CREATE EXTENSION timescaledb; SELECT timescaledb_pre_restore()'))
            Run "$toolRoot/bin/pg_restore.exe" ($params + @('--exit-on-error','-d','parity_history_restore',$backup))
            Run "$toolRoot/bin/psql.exe" ($restore + @('-c','SELECT timescaledb_post_restore()'))
            $env:PARITY_HISTORY_LAB_RESTORED='1'
            Run $verifier @('verify',$Candidate,'--observations',"$Observations",'--candles',"$Candles")
        }
    } else {
        $backup = Join-Path $run 'evaluation-stopped-copy'
        if (Test-Path -LiteralPath $backup) { throw 'Backup already exists' }
        # QuestDB's managed checkpoint is unavailable on Windows. Verify this
        # offline data copy after stopping the only writer and the engine.
        & $launch -Candidate quest -Tools $toolRoot -Label $Label -Stop
        Measure-Step 'stopped_copy' {
            New-Item -ItemType Directory $backup | Out-Null
            Copy-Item -LiteralPath (Join-Path $run 'db') -Destination $backup -Recurse
            [ordered]@{backup_bytes=(Get-ChildItem $backup -Recurse -File | Measure-Object -Property Length -Sum).Sum} | ConvertTo-Json -Compress
        }
        # The service state and credentials stay outside the data archive.
        $restored = Join-Path $repo "target/phase-3r/quest-$Label-restore"
        if (Test-Path -LiteralPath $restored) { throw 'Restore destination already exists' }
        Measure-Step 'restore_and_verify' {
            New-Item -ItemType Directory $restored | Out-Null
            Copy-Item -LiteralPath (Join-Path $backup 'db') -Destination $restored -Recurse
            New-Item -ItemType Directory (Join-Path $restored 'conf') | Out-Null
            $secret = [guid]::NewGuid().ToString('N')
            Set-Content -Encoding Ascii (Join-Path $restored 'lab-key') $secret
            $config = Join-Path $restored 'conf/server.conf'
            Copy-Item (Join-Path $PSScriptRoot 'quest-server.conf') $config
            Add-Content $config @("pg.password=$secret","http.password=$secret")
            $env:PARITY_HISTORY_LAB_PASSWORD=$secret
            & $launch -Candidate quest -Tools $toolRoot -Label "$Label-restore" -Restart
            $deadline = [DateTime]::UtcNow.AddSeconds(25)
            do {
                try { QuestSql 'select 1' | Out-Null; break }
                catch { if ([DateTime]::UtcNow -ge $deadline) { throw }; Start-Sleep -Milliseconds 200 }
            } while ($true)
            Run $verifier @('verify',$Candidate,'--observations',"$Observations",'--candles',"$Candles")
        }
    }
} finally {
    Remove-Item Env:\PGPASSWORD,Env:\PARITY_HISTORY_LAB_PASSWORD,Env:\PARITY_HISTORY_LAB_RESTORED -ErrorAction SilentlyContinue
}
