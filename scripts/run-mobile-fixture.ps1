param(
    [string] $PgBin = 'C:\Program Files\PostgreSQL\18\bin',
    [string] $Binary = 'target/release/parity-gateway.exe',
    [string] $Certificate = 'target/phase-5-assignment-1/localhost.crt',
    [string] $PrivateKey = 'target/phase-5-assignment-1/localhost.key',
    [int] $Rate = 100,
    [int] $Seconds = 180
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
    $cert = (Resolve-Path -LiteralPath $Certificate).Path
    $key = (Resolve-Path -LiteralPath $PrivateKey).Path
    $exe = (Resolve-Path -LiteralPath $Binary).Path
    New-Item -ItemType Directory -Path $root | Out-Null
    [IO.File]::WriteAllText($credentialFile, $password)
    Run-Checked (Join-Path $PgBin 'initdb.exe') @('-D',$data,'-U','parity_test_admin','--auth=scram-sha-256',"--pwfile=$credentialFile",'--encoding=UTF8','--locale=C','--no-instructions')
    Remove-Item -LiteralPath $credentialFile
    $starter = Start-Process -FilePath $pgCtl -ArgumentList ('start -D "{0}" -l "{1}" -o "-h 127.0.0.1 -p {2} -c timezone=UTC" -w -t 20' -f $data,(Join-Path $root 'postgres.log'),$port) -WindowStyle Hidden -PassThru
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
    foreach ($name in $config.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name,'Process')
        [Environment]::SetEnvironmentVariable($name,$config[$name],'Process')
    }
    $db = @('-X','-w','-v','ON_ERROR_STOP=1','-h','127.0.0.1','-p',"$port",'-U','parity_test_admin')
    Run-Checked $psql ($db + @('-d','postgres','-c',"CREATE DATABASE $database"))
    Run-Checked $psql ($db + @('-d',$database,'-f','bootstrap/roles.sql'))
    Run-Checked $exe @('mobile-fixture','--cert',$cert,'--key',$key,'--rate',"$Rate",'--seconds',"$Seconds")
} finally {
    if (Test-Path -LiteralPath (Join-Path $data 'postmaster.pid')) {
        & $pgCtl stop -m fast -w -D $data
    }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name],'Process') }
    Pop-Location
}
