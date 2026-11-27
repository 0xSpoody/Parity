param(
    [string] $PgBin = 'C:\Program Files\PostgreSQL\18\bin',
    [string] $Binary = 'target/release/parity-gateway.exe',
    [string] $Certificate = 'target/phase-5-assignment-1/localhost.crt',
    [string] $PrivateKey = 'target/phase-5-assignment-1/localhost.key',
    [int] $Rate = 100,
    [int] $Seconds = 180,
    [switch] $Charts,
    [switch] $Execution,
    [ValidateRange(5,900)] [int] $SessionSeconds = 300,
    [ValidateSet('Lifecycle','Expiry','Disabled')] [string] $VerifyExecution,
    [ValidateSet('Lifecycle','Split','Combined','Mixed','Emulator')] [string] $VerifyPortfolio,
    [ValidatePattern('^emulator-\d+$')] [string] $PortfolioEmulator = 'emulator-5554',
    [ValidatePattern('^[a-z0-9-]+$')] [string] $PortfolioArtifacts = 'emulator-release',
    [switch] $VerifyChartFaults
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$temp = (Get-Item -LiteralPath ([IO.Path]::GetTempPath())).FullName
$id = [Guid]::NewGuid().ToString('N')
$root = Join-Path $temp "parity-mobile-$id"
$data = Join-Path $root 'data'
$database = "parity_test_$id"
$password = [Guid]::NewGuid().ToString('N')
$saved = @{}
$credentialFile = Join-Path $root 'initial-password'
$pgCtl = Join-Path $PgBin 'pg_ctl.exe'
$psql = Join-Path $PgBin 'psql.exe'
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
try { $listener.Start(); $port = $listener.LocalEndpoint.Port } finally { $listener.Stop() }

function Run-Checked([string] $Exe, [string[]] $Parameters) {
    $ErrorActionPreference = 'Continue'
    & $Exe @Parameters
    if ($LASTEXITCODE) { throw "$(Split-Path -Leaf $Exe) exited $LASTEXITCODE" }
}

Push-Location -LiteralPath $repo
try {
    if ($VerifyChartFaults -and -not $Charts) { throw 'Chart fault verification requires -Charts' }
    if ($VerifyChartFaults -and $VerifyExecution) { throw 'Run one fixture verification per cluster' }
    if ($VerifyPortfolio -and (-not $Execution -or $VerifyExecution -or $VerifyChartFaults)) { throw 'Run portfolio verification with its own execution fixture' }
    if ($VerifyPortfolio -eq 'Mixed' -and -not $Charts) { throw 'Mixed portfolio verification requires charts and historical ingestion' }
    if ($VerifyPortfolio -eq 'Emulator' -and -not $Charts) { throw 'Portfolio emulator verification requires charts' }
    if ($VerifyExecution -eq 'Disabled' -and $Execution) { throw 'Disabled verification requires execution to be off' }
    if ($VerifyExecution -in @('Lifecycle','Expiry') -and -not $Execution) { throw 'Execution verification requires -Execution' }
    if ($VerifyExecution -eq 'Expiry' -and $SessionSeconds -gt 10) { throw 'Use -SessionSeconds 5 for expiry verification' }
    $cert = (Resolve-Path -LiteralPath $Certificate).Path
    $key = (Resolve-Path -LiteralPath $PrivateKey).Path
    $exe = (Resolve-Path -LiteralPath $Binary).Path
    New-Item -ItemType Directory -Path $root | Out-Null
    [IO.File]::WriteAllText($credentialFile, $password)
    Run-Checked (Join-Path $PgBin 'initdb.exe') @('-D',$data,'-U','parity_test_admin','--auth=scram-sha-256',"--pwfile=$credentialFile",'--encoding=UTF8','--locale=C','--no-instructions')
    Remove-Item -LiteralPath $credentialFile
    $historySettings = if ($Charts) { ' -c shared_preload_libraries=timescaledb -c timescaledb.telemetry_level=off' } else { '' }
    $starter = Start-Process -FilePath $pgCtl -ArgumentList ('start -D "{0}" -l "{1}" -o "-h 127.0.0.1 -p {2} -c timezone=UTC{3}" -w -t 20' -f $data,(Join-Path $root 'postgres.log'),$port,$historySettings) -WindowStyle Hidden -PassThru
    $readyBy = [DateTime]::UtcNow.AddSeconds(20)
    do {
        & (Join-Path $PgBin 'pg_isready.exe') -q -h 127.0.0.1 -p $port -t 1
        $ready = $LASTEXITCODE -eq 0
        if (-not $ready) { Start-Sleep -Milliseconds 120 }
    } until ($ready -or [DateTime]::UtcNow -ge $readyBy)
    $starter.Dispose()
    if (-not $ready) { throw 'Disposable cluster failed to start' }
    $config = @{
        PGPASSWORD=$password
        PARITY_MOBILE_TEST_DATABASE_URL="postgresql://parity_test_admin:${password}@127.0.0.1:${port}/${database}"
        PARITY_GATEWAY_SECRET='parity-android-disposable-fixture-session-v1'
    }
    $history = 'parity_history_test_' + $id
    $broker = 'parity_test_' + [Guid]::NewGuid().ToString('N')
    $config.PARITY_MOBILE_BROKER_DATABASE_URL = if ($Execution) { "postgresql://parity_test_admin:${password}@127.0.0.1:${port}/${broker}" } else { $null }
    $config.PARITY_MOBILE_SESSION_SECONDS = if ($Execution) { "$SessionSeconds" } else { $null }
    $config.PARITY_PORTFOLIO_PROFILE = if ($VerifyPortfolio -in @('Split','Combined','Mixed')) { $VerifyPortfolio.ToLowerInvariant() } else { $null }
    if ($Charts) {
        $config.PARITY_MOBILE_HISTORY_URL = "postgresql://parity_test_admin:${password}@127.0.0.1:${port}/${history}"
        $config.PARITY_MOBILE_HISTORY_AUTHORITY = "postgresql://parity_test_admin:${password}@127.0.0.1:${port}/parity_history_test_$([Guid]::NewGuid().ToString('N'))"
    } else {
        $config.PARITY_MOBILE_HISTORY_URL = $null
        $config.PARITY_MOBILE_HISTORY_AUTHORITY = $null
    }
    foreach ($name in $config.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name,'Process')
        [Environment]::SetEnvironmentVariable($name,$config[$name],'Process')
    }
    $db = @('-X','-w','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',"$port",'-U','parity_test_admin')
    Run-Checked $psql ($db + @('-d','postgres','-c',"CREATE DATABASE $database"))
    Run-Checked $psql ($db + @('-d',$database,'-f','bootstrap/roles.sql'))
    if ($Execution) {
        Run-Checked $psql ($db + @('-d','postgres','-c',"CREATE DATABASE $broker"))
    }
    if ($Charts) {
        $authority = $config.PARITY_MOBILE_HISTORY_AUTHORITY.Split('/')[-1]
        Run-Checked $psql ($db + @('-d','postgres','-c',"CREATE DATABASE $history"))
        Run-Checked $psql ($db + @('-d','postgres','-c',"CREATE DATABASE $authority"))
    }
    if ($VerifyChartFaults -or $VerifyExecution -or $VerifyPortfolio) {
        $stdout = Join-Path $root 'gateway.log'
        $stderr = Join-Path $root 'gateway-errors.log'
        $arguments = 'mobile-fixture --cert "{0}" --key "{1}" --rate {2} --seconds {3}' -f $cert,$key,$Rate,$Seconds
        $gateway = Start-Process -FilePath $exe -ArgumentList $arguments -WindowStyle Hidden -PassThru `
            -RedirectStandardOutput $stdout -RedirectStandardError $stderr
        try {
            $until = [DateTime]::UtcNow.AddSeconds(35)
            do {
                if ($gateway.HasExited) { throw 'Mobile verification fixture exited before readiness' }
                $ready = Select-String -LiteralPath $stdout -SimpleMatch 'MOBILE_FIXTURE_READY' -Quiet
                if (-not $ready) { Start-Sleep -Milliseconds 150 }
            } until ($ready -or [DateTime]::UtcNow -ge $until)
            if (-not $ready) { throw 'Mobile verification fixture did not become ready' }
            $python = Get-Command python -CommandType Application | Select-Object -First 1 -ExpandProperty Source
            if ($VerifyChartFaults) {
                Run-Checked $python @('scripts/check-mobile-charts.py','--ca',$cert,'--faults',$psql)
                if (-not $gateway.WaitForExit(10000) -or $gateway.ExitCode -ne 0) { throw 'Chart fixture did not close after revocation' }
            } elseif ($VerifyPortfolio -eq 'Emulator') {
                $device = @('-s',$PortfolioEmulator)
                $artifacts = Join-Path 'target/phase-6-assignment-3' $PortfolioArtifacts
                New-Item -ItemType Directory -Force $artifacts | Out-Null
                $adb = (Get-Command adb -CommandType Application | Select-Object -First 1).Source
                Run-Checked $adb ($device + @('reverse','tcp:8790','tcp:8790'))
                Run-Checked $adb ($device + @('reverse','tcp:8791','tcp:8791'))
                Run-Checked $adb ($device + @('install','-r','android/build/outputs/apk/debug/Parity-debug.apk'))
                Run-Checked $adb ($device + @('install','-r','android/build/outputs/apk/androidTest/debug/Parity-debug-androidTest.apk'))
                Run-Checked $adb ($device + @('shell','am','instrument','-w','-e','charts','true','-e','portfolio','true',
                    'dev.parity.mobile.fixture.debug.test/androidx.test.runner.AndroidJUnitRunner')) |
                    Tee-Object "$artifacts/instrumentation.log"
                if (-not (Select-String -Quiet -Path "$artifacts/instrumentation.log" -Pattern 'OK \(5 tests\)')) {
                    throw 'Portfolio instrumentation did not complete'
                }
                Run-Checked $adb ($device + @('install','-r','android/build/outputs/apk/release/Parity-release.apk'))
                Run-Checked $python @('-u','scripts/profile-mobile-portfolio.py','--serial',$PortfolioEmulator,'--output',$artifacts)
            } elseif ($VerifyPortfolio) {
                $check = @('-u','scripts/check-mobile-portfolio.py','--ca',$cert)
                if ($VerifyPortfolio -ne 'Lifecycle') { $check += @('--measure','300','--measure-only') }
                else { $check += @('--psql',$psql) }
                if ($VerifyPortfolio -eq 'Mixed') { $check += '--mixed' }
                Run-Checked $python $check
            } else {
                $check = @('-u','scripts/check-mobile-execution.py','--ca',$cert)
                if ($VerifyExecution -ne 'Lifecycle') { $check += '--' + $VerifyExecution.ToLowerInvariant() }
                Run-Checked $python $check
            }
        } finally {
            if (-not $gateway.HasExited) { Stop-Process -Id $gateway.Id }
            $gateway.Dispose()
            Get-Content -LiteralPath $stdout,$stderr
        }
    } else {
        Run-Checked $exe @('mobile-fixture','--cert',$cert,'--key',$key,'--rate',"$Rate",'--seconds',"$Seconds")
    }
} finally {
    if (Test-Path -LiteralPath (Join-Path $data 'postmaster.pid')) {
        & $pgCtl stop -m fast -w -D $data
    }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name],'Process') }
    Pop-Location
}
