param(
    [string] $PgBin = 'C:\Program Files\PostgreSQL\18\bin',
    [switch] $Offline,
    [ValidateSet(0,10000,100000,1000000)] [int] $BenchmarkRows = 0,
    [ValidateSet(0,10000,100000)] [int] $ReferenceBenchmarkRows = 0,
    [switch] $ReferenceProfile,
    [switch] $ReferenceMatrix,
    [switch] $ReferenceBackupCheck,
    [switch] $InvestmentBenchmark,
    [switch] $InvestmentBackupCheck,
    [switch] $MarketsBenchmark,
    [ValidateSet(0,10000,100000,250000)] [int] $RuntimeDatabaseRows = 0,
    [switch] $Execution,
    [switch] $ExecutionBenchmark,
    [switch] $Portfolio,
    [switch] $PortfolioRelease,
    [switch] $PortfolioBenchmark,
    [switch] $Identity,
    [switch] $IdentityRelease,
    [switch] $IdentityPilot
)
$ErrorActionPreference = 'Stop'
$selected = @($BenchmarkRows,$ReferenceBenchmarkRows,$InvestmentBenchmark,$MarketsBenchmark,$RuntimeDatabaseRows | Where-Object { $_ })
if ($selected.Count -gt 1) { throw 'Run one benchmark workload per test cluster' }
if (($ReferenceMatrix -or $ReferenceProfile) -and -not $ReferenceBenchmarkRows) { throw 'Supply a reference benchmark size' }
if ($ReferenceProfile -and $ReferenceMatrix) { throw 'Run statement profiling and the concurrency matrix separately' }
if ($ReferenceBackupCheck -and (-not $ReferenceMatrix -or $ReferenceBenchmarkRows -ne 10000)) { throw 'The reference restore check uses the 10,000-contract matrix' }
if ($InvestmentBackupCheck -and -not $InvestmentBenchmark) { throw 'The investment restore check uses the mixed benchmark database' }
if (($Execution -or $ExecutionBenchmark) -and $selected.Count) { throw 'Use a separate execution fixture' }
if ($Execution -and $ExecutionBenchmark) { throw 'Select execution verification or its release workload' }
if (($Portfolio -or $PortfolioBenchmark) -and ($Execution -or $ExecutionBenchmark -or $selected.Count)) { throw 'Use a separate portfolio fixture' }
if ($Portfolio -and $PortfolioBenchmark) { throw 'Select portfolio verification or its release workload' }
if ($PortfolioRelease -and -not $Portfolio) { throw 'Use -Portfolio with -PortfolioRelease' }
if ($IdentityRelease -and -not $Identity) { throw 'Use -Identity with -IdentityRelease' }
if ($IdentityPilot -and -not $Identity) { throw 'Use -Identity with -IdentityPilot' }
if ($Identity -and ($Portfolio -or $PortfolioBenchmark -or $Execution -or $ExecutionBenchmark -or $selected.Count)) { throw 'Use a separate identity fixture' }

function Invoke-Checked([string] $Executable, [string[]] $Arguments) {
    $ErrorActionPreference = 'Continue'
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$(Split-Path -Leaf $Executable) failed with exit code $LASTEXITCODE" }
}

function Restore-Check([string] $Original, [string] $Label, [string[]] $Tables) {
    $restore = 'parity_test_' + [Guid]::NewGuid().ToString('N')
    $dump = Join-Path $root 'catalog.backup'
    $parent = @('-h','127.0.0.1','-p',"$port",'-U',$user,'-w')
    $timer = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Checked (Join-Path $PgBin 'pg_dump.exe') ($parent + @('-Fc','-f',$dump,$Original))
    $dumpMs = $timer.Elapsed.TotalMilliseconds
    Invoke-Checked $psql ($databaseArgs + @('-d','postgres','-c',"CREATE DATABASE $restore"))
    $timer.Restart()
    Invoke-Checked (Join-Path $PgBin 'pg_restore.exe') ($parent + @('--exit-on-error','-d',$restore,$dump))
    $restoreMs = $timer.Elapsed.TotalMilliseconds
    $queries = @('SELECT ops.catalog_version();')
    foreach ($table in $Tables) {
        $queries += "SELECT count(*), md5(coalesce(string_agg(digest, '' ORDER BY digest), '')) FROM (SELECT md5(row_to_json(t)::text) AS digest FROM $table AS t) AS rows;"
    }
    $statement = $queries -join ' '
    $before = Invoke-Checked $psql ($databaseArgs + @('-At','-d',$Original,'-c',$statement))
    $after = Invoke-Checked $psql ($databaseArgs + @('-At','-d',$restore,'-c',$statement))
    if (($before -join ' ') -ne ($after -join ' ')) { throw 'Restored catalog fingerprint differs' }
    $metrics = @{dump_ms=$dumpMs; restore_ms=$restoreMs; bytes=(Get-Item -LiteralPath $dump).Length}
    Write-Output "$Label $($metrics | ConvertTo-Json -Compress)"
}

$repo = Split-Path -Parent $PSScriptRoot
$tempParent = (Get-Item -LiteralPath ([IO.Path]::GetTempPath())).FullName
$suffix = [Guid]::NewGuid().ToString('N')
$root = Join-Path $tempParent "parity-db-$suffix"
$data = Join-Path $root 'data'
$user = 'parity_test_admin'
$password = [Guid]::NewGuid().ToString('N') + [Guid]::NewGuid().ToString('N')
$passwordFile = Join-Path $root 'init-password'
$initdb = Join-Path $PgBin 'initdb.exe'
$pgCtl = Join-Path $PgBin 'pg_ctl.exe'
$pgReady = Join-Path $PgBin 'pg_isready.exe'
$psql = Join-Path $PgBin 'psql.exe'
foreach ($binary in @($initdb,$pgCtl,$pgReady,$psql)) {
    if (-not (Test-Path -LiteralPath $binary -PathType Leaf)) { throw "Missing PostgreSQL binary $binary" }
}
$db = @{}
foreach ($label in @('primary','fresh','ingest','reference','investment','markets','runtime','execution','broker')) {
    $db[$label] = 'parity_test_' + [Guid]::NewGuid().ToString('N')
}
$dbVariables = @{
    primary='PARITY_TEST_DATABASE_URL'
    fresh='PARITY_FRESH_TEST_DATABASE_URL'
    ingest='PARITY_IMPORT_TEST_DATABASE_URL'
    reference='PARITY_REFERENCE_TEST_DATABASE_URL'
    investment='PARITY_INVESTMENT_TEST_DATABASE_URL'
    markets='PARITY_MARKETS_TEST_DATABASE_URL'
    runtime='PARITY_RUNTIME_TEST_DATABASE_URL'
    execution='PARITY_EXECUTION_TEST_DATABASE_URL'
    broker='PARITY_SYNTHETIC_BROKER_TEST_DATABASE_URL'
}
$settings = @{
    PGPASSWORD=$password
    PARITY_BENCHMARK_ROWS=[string]$BenchmarkRows
    PARITY_REFERENCE_BENCHMARK_ROWS=[string]$ReferenceBenchmarkRows
    PARITY_REFERENCE_PROFILE=$(if ($ReferenceProfile) { '1' } else { $null })
    PARITY_RUNTIME_DATABASE_ROWS=[string]$RuntimeDatabaseRows
    PARITY_EXECUTION_BENCHMARK=$(if ($ExecutionBenchmark) { '1' } else { $null })
    PARITY_EXECUTION_TEST_PGCTL=$(if ($Execution) { $pgCtl } else { $null })
    PARITY_EXECUTION_TEST_PGDATA=$(if ($Execution) { $data } else { $null })
    PARITY_EXECUTION_TEST_WRITER_PASSWORD=$(if ($Execution -or $ExecutionBenchmark) { [Guid]::NewGuid().ToString('N') })
    PARITY_EXECUTION_TEST_BROKER_PASSWORD=$(if ($Execution -or $ExecutionBenchmark) { [Guid]::NewGuid().ToString('N') })
    PARITY_PORTFOLIO_TEST_PGCTL=$(if ($Portfolio) { $pgCtl } else { $null })
    PARITY_PORTFOLIO_TEST_PGDATA=$(if ($Portfolio) { $data } else { $null })
    PARITY_PORTFOLIO_BENCHMARK=$(if ($PortfolioBenchmark) { '1' } else { $null })
    PARITY_PORTFOLIO_TEST_PASSWORD=$(if ($Portfolio -or $PortfolioBenchmark) { [Guid]::NewGuid().ToString('N') } else { $null })
}
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
try {
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
} finally {
    $listener.Stop()
}
New-Item -ItemType Directory -Path $root | Out-Null
Push-Location -LiteralPath $repo
$saved = @{}
try {
    [IO.File]::WriteAllText($passwordFile, $password)
    Invoke-Checked $initdb @('-D',$data,"--username=$user",'--auth=scram-sha-256',"--pwfile=$passwordFile",'--encoding=UTF8','--locale=C','--no-instructions')
    Remove-Item -LiteralPath $passwordFile
    $profile = if ($ReferenceProfile) { ' -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track_planning=on -c track_functions=pl -c track_io_timing=on' } else { '' }
    $launch = @{
        FilePath=$pgCtl
        ArgumentList=('start -D "{0}" -l "{1}" -o "-h 127.0.0.1 -p {2} -c timezone=UTC{3}" -w -t 15' -f $data,(Join-Path $root 'postgres.log'),$port,$profile)
        WindowStyle='Hidden'
        PassThru=$true
        RedirectStandardOutput=(Join-Path $root 'start-out.log')
        RedirectStandardError=(Join-Path $root 'start-err.log')
    }
    $startup = Start-Process @launch
    $deadline = [DateTime]::UtcNow.AddSeconds(20)
    do {
        & $pgReady -q -h 127.0.0.1 -p $port -t 1
        $ready = $LASTEXITCODE -eq 0
        if (-not $ready) { Start-Sleep -Milliseconds 100 }
    } until ($ready -or [DateTime]::UtcNow -ge $deadline)
    $startup.Dispose()
    if (-not $ready) { Get-Content -LiteralPath $launch.RedirectStandardError; throw 'PostgreSQL test server failed to start' }
    $databases = if ($Identity) { @('primary') } elseif ($Portfolio -or $PortfolioBenchmark) { @('execution') } elseif ($Execution -or $ExecutionBenchmark) { @('execution','broker') } elseif ($BenchmarkRows) { @('ingest') } elseif ($ReferenceBenchmarkRows) { @('reference') } elseif ($InvestmentBenchmark) { @('investment') } elseif ($MarketsBenchmark) { @('markets') } elseif ($RuntimeDatabaseRows) { @('runtime') } else { @($db.Keys | Where-Object { $_ -notin @('execution','broker') }) }
    foreach ($label in $databases) {
        $settings[$dbVariables[$label]] = "postgresql://${user}:${password}@127.0.0.1:${port}/$($db[$label])"
    }
    foreach ($key in $settings.Keys) {
        $saved[$key] = [Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    $databaseArgs = @('-X','-w','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',"$port",'-U',$user)
    foreach ($label in $databases) {
        $database = $db[$label]
        Invoke-Checked $psql ($databaseArgs + @('-d','postgres','-c',"CREATE DATABASE $database"))
        Invoke-Checked $psql ($databaseArgs + @('-d',$database,'-f',(Join-Path $repo 'bootstrap/roles.sql')))
    }
    Invoke-Checked $psql ($databaseArgs + @('-d','postgres','-f',(Join-Path $repo 'tests/sql/runtime_roles.sql')))
    if ($Portfolio -or $PortfolioBenchmark) {
        Invoke-Checked $psql ($databaseArgs + @('-d',$db.execution,'-c','CREATE ROLE parity_execution NOLOGIN'))
    } elseif ($Execution -or $ExecutionBenchmark) {
        Invoke-Checked $psql ($databaseArgs + @('-d',$db.execution,'-f',(Join-Path $repo 'tests/sql/execution_roles.sql')))
        Invoke-Checked $psql ($databaseArgs + @('-d','postgres','-c',"GRANT CONNECT ON DATABASE $($db.broker) TO parity_test_broker"))
    }
    if ($ReferenceProfile) {
        Invoke-Checked $psql ($databaseArgs + @('-d',$db.reference,'-c','CREATE SCHEMA parity_perf; CREATE EXTENSION pg_stat_statements SCHEMA parity_perf; CREATE EXTENSION pg_buffercache SCHEMA parity_perf'))
    }
    $cargoArgs = @('test','--locked')
    if ($Offline) { $cargoArgs += '--offline' }
    if ($Identity) {
        if ($IdentityRelease) { $cargoArgs += '--release' }
        $identityTest = if ($IdentityPilot) { 'pilot_http' } else { 'durable_identity' }
        Invoke-Checked 'cargo' ($cargoArgs + @('--lib',"identity::tests::$identityTest",'--','--ignored','--exact','--nocapture'))
    } elseif ($Portfolio -or $PortfolioBenchmark) {
        if ($PortfolioBenchmark -or $PortfolioRelease) { $cargoArgs += '--release' }
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','portfolio','--','--ignored','--exact','--nocapture','portfolio_db::durable_portfolio'))
    } elseif ($Execution -or $ExecutionBenchmark) {
        if ($ExecutionBenchmark) { $cargoArgs += '--release' }
        Invoke-Checked 'cargo' ($cargoArgs + @('--lib','execution::worker::tests::integrated','--','--ignored','--exact','--nocapture'))
    } elseif ($BenchmarkRows) {
        Invoke-Checked 'cargo' ($cargoArgs + @('--release','--test','ingestion','--','--ignored','--nocapture','synthetic_benchmark'))
    } elseif ($ReferenceBenchmarkRows) {
        $workload = if ($ReferenceMatrix) { 'reference_matrix' } else { 'reference_benchmark' }
        Invoke-Checked 'cargo' ($cargoArgs + @('--release','--test','reference','--','--ignored','--nocapture',$workload))
        if ($ReferenceBackupCheck) {
            Restore-Check $db.reference 'REFERENCE_BACKUP' @(
                'instrument.instrument','instrument.listing','instrument.derivative_contract',
                'instrument.identifier_assignment','instrument.contract_specification','ops.checkpoint'
            )
        }
    } elseif ($InvestmentBenchmark) {
        Invoke-Checked 'cargo' ($cargoArgs + @('--release','--test','investment','--','--ignored','--nocapture','mixed_workload'))
        if ($InvestmentBackupCheck) {
            Restore-Check $db.investment 'INVESTMENT_BACKUP' @(
                'instrument.issued_security','instrument.identifier_assignment','instrument.scheme_profile',
                'instrument.fund_external_code','instrument.debt_terms','instrument.debt_status',
                'instrument.preference_terms','ops.checkpoint'
            )
        }
    } elseif ($MarketsBenchmark) {
        Invoke-Checked 'cargo' ($cargoArgs + @('--release','--test','markets','--','--ignored','--nocapture','listed_workload'))
    } elseif ($RuntimeDatabaseRows) {
        Invoke-Checked 'cargo' ($cargoArgs + @('--release','--test','runtime_catalog','--','--ignored','--nocapture','runtime_postgres_workload'))
    } else {
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','database','--','--ignored','--nocapture'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','ingestion','--','--nocapture','--skip','synthetic_benchmark'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','ingestion','--','--ignored','--nocapture','publication_pipeline'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','reference','--','--nocapture'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','reference','--','--ignored','--nocapture','reference_pipeline'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','investment_audit','--','--nocapture'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','investment','--','--ignored','--nocapture','investment_pipeline'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','markets','--','--nocapture'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','markets','--','--ignored','--nocapture','listed_pipeline'))
        Invoke-Checked 'cargo' ($cargoArgs + @('--test','runtime_catalog','--','--ignored','--nocapture','supervised_runtime_release'))
    }
} finally {
    try {
        $expected = Join-Path $tempParent "parity-db-$suffix"
        if (Test-Path -LiteralPath $root) {
            $resolved = (Get-Item -LiteralPath $root).FullName
            if ($resolved -ne $expected) { throw 'Isolated cluster path mismatch' }
            if (Test-Path -LiteralPath (Join-Path $data 'postmaster.pid')) {
                Invoke-Checked $pgCtl @('stop','-D',$data,'-m','fast','-w','-t','20')
            }
            Remove-Item -LiteralPath $resolved -Recurse -Force
        }
    } finally {
        foreach ($key in $saved.Keys) { [Environment]::SetEnvironmentVariable($key,$saved[$key],'Process') }
        Pop-Location
    }
}
