param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [Parameter(Mandatory)] [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label,
    [Parameter(Mandatory)] [string] $Binary,
    [ValidateRange(2048,10000000)] [int] $Observations=1020000
)
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run=Join-Path $repo "target/phase-3r/$Candidate-$Label"
$logs=Join-Path $repo "target/phase-3r/profile-$Candidate-$Label"
$launcher=Join-Path $PSScriptRoot 'run-windows.ps1'
$verifier=(Resolve-Path -LiteralPath $Binary).Path
$toolRoot=(Resolve-Path -LiteralPath $Tools).Path
if(Test-Path -LiteralPath $logs){throw 'Profile evidence already exists'}
New-Item -ItemType Directory $logs | Out-Null
$page='FROM (SELECT ts,id,rev,series,kind,ticks,units,detail, row_number() OVER (PARTITION BY ts,id ORDER BY rev DESC) AS rank FROM history_candles WHERE series=1) AS history_page WHERE rank=1 AND kind=1 ORDER BY ts DESC,id DESC LIMIT 1000'

& $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Restart
try {
    $env:PARITY_HISTORY_LAB_PASSWORD=Get-Content -LiteralPath (Join-Path $run 'lab-key')
    if ($Candidate -eq 'timescale') {
        $env:PGPASSWORD=$env:PARITY_HISTORY_LAB_PASSWORD
        $fields='CAST(CAST(EXTRACT(EPOCH FROM ts)*1000000 AS BIGINT) AS TEXT),CAST(id AS TEXT) AS f1,CAST(rev AS TEXT) AS f2,CAST(series AS TEXT),CAST(kind AS TEXT),CAST(ticks AS TEXT),CAST(units AS TEXT),detail'
        $q="EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) SELECT $fields $page"
        foreach ($i in 1..12){
            $response=& "$toolRoot/bin/psql.exe" -h 127.0.0.1 -p 55430 -U parity_history -d postgres -X -At -v ON_ERROR_STOP=1 -c $q
            if ($LASTEXITCODE) {throw "Server profile $i failed"}
            $response | Set-Content -Encoding utf8 (Join-Path $logs "server-$i.json")
        }
    } else {
        $auth=[Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("parity_history:$env:PARITY_HISTORY_LAB_PASSWORD"))
        $fields='CAST(CAST(ts AS LONG) AS VARCHAR),CAST(id AS VARCHAR) AS f1,CAST(rev AS VARCHAR) AS f2,CAST(series AS VARCHAR),CAST(kind AS VARCHAR),CAST(ticks AS VARCHAR),CAST(units AS VARCHAR),detail'
        $uri='http://127.0.0.1:59000/api/v1/sql/execute?timings=true&query='+[uri]::EscapeDataString("SELECT $fields $page")
        $deadline=[DateTime]::UtcNow.AddSeconds(20)
        while (!(Get-NetTCPConnection -State Listen -LocalPort 59000 -ErrorAction SilentlyContinue)) {
            if ([DateTime]::UtcNow -ge $deadline) {throw 'QuestDB did not start'}
            Start-Sleep -Milliseconds 250
        }
        foreach ($i in 1..12){
            $response=Invoke-RestMethod $uri -Headers @{Authorization="Basic $auth";'Statement-Timeout'='20000'} -TimeoutSec 25
            if($response.dataset.Count -ne 1000){throw 'Expected 1000 returned candles'}
            $response.timings | ConvertTo-Json -Compress | Add-Content -Encoding utf8 (Join-Path $logs 'server.jsonl')
        }
    }
    foreach ($shape in 'replay','trades','quotes','depth','index','open-interest','session-volume') {
        & $verifier read $Candidate --shape $shape --series 0 --count 100 --samples 30 --observation-prefix $Observations *> (Join-Path $logs "$shape.log")
        if ($LASTEXITCODE) { Write-Output "Preserved failed $shape workload" }
    }
} finally {
    & $launcher -Candidate $Candidate -Tools $toolRoot -Label $Label -Stop
    Remove-Item Env:\PGPASSWORD,Env:\PARITY_HISTORY_LAB_PASSWORD -ErrorAction SilentlyContinue
}
