param(
    [Parameter(Mandatory)] [ValidateSet('quest','timescale')] [string] $Candidate,
    [Parameter(Mandatory)] [string] $Tools,
    [ValidatePattern('^[a-zA-Z0-9-]+$')] [string] $Label = 'smoke',
    [string] $Java = 'C:/Program Files/Android/Android Studio/jbr/bin/java.exe',
    [switch] $Stop,
    [switch] $Restart,
    [switch] $Immediate
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$artifacts = Join-Path $repo 'target/phase-3r'
$run = Join-Path $artifacts "$Candidate-$Label"
$toolsPath = (Resolve-Path -LiteralPath $Tools).Path
$toolsInstall = [IO.Path]::GetFullPath($toolsPath)
$parent = [IO.Path]::GetFullPath($artifacts)
if (!$toolsInstall.StartsWith("$parent\", [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Use the verified packages or a private PostgreSQL copy under target/phase-3r'
}

function Invoke-Checked([string] $Exe, [string[]] $Arguments) {
    & $Exe @Arguments
    if ($LASTEXITCODE) { throw "$Exe exited with $LASTEXITCODE" }
}

function Start-TestPostgres([string] $Exe, [string] $Data) {
    $stamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffffffZ')
    $serverLog = Join-Path $run 'postgres.log'
    $process = Start-Process -FilePath $Exe -ArgumentList @('start','-D',"`"$Data`"","-l","`"$serverLog`"","-w","-t","20") `
        -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $run "pgctl-$stamp.log") `
        -RedirectStandardError (Join-Path $run "pgctl-$stamp.stderr.log")
    $null=$process.Handle
    if (!$process.WaitForExit(25000)) { throw 'The isolated PostgreSQL launcher did not exit within its startup deadline' }
    if ($process.ExitCode) { throw "The isolated PostgreSQL launcher exited $($process.ExitCode). See $serverLog." }
}

if ($Candidate -eq 'quest') {
    $jar = Join-Path $toolsPath 'questdb.jar'
    if ($Stop) {
        $pidFile = Join-Path $run 'java.pid'
        $server = Get-CimInstance Win32_Process -Filter "ProcessId = $([int](Get-Content $pidFile))"
        if (!$server -or $server.Name -ne 'java.exe' -or !$server.CommandLine.Contains($run) -or !$server.CommandLine.Contains($jar)) {
            throw 'Cannot verify the isolated QuestDB process identity'
        }
        Stop-Process -Id $server.ProcessId
        return
    }
    if ((Get-NetTCPConnection -State Listen -LocalPort 59000,58812 -ErrorAction SilentlyContinue)) {
        throw 'An isolated QuestDB test port is already in use'
    }
    if (!$Restart) {
        if (Test-Path -LiteralPath $run) { throw 'Choose a fresh label' }
        New-Item -ItemType Directory (Join-Path $run 'conf') -Force | Out-Null
        $config = Join-Path $run 'conf/server.conf'
        Copy-Item (Join-Path $PSScriptRoot 'quest-server.conf') $config
        $secret = [guid]::NewGuid().ToString('N')
        Set-Content -Encoding Ascii (Join-Path $run 'lab-key') $secret
        Add-Content $config "pg.password=$secret"
        Add-Content $config "http.password=$secret"
    } elseif (!(Test-Path -LiteralPath (Join-Path $run 'conf/server.conf'))) {
        throw 'No existing, isolated profile'
    }
    $arguments = @('-Xmx1g','-XX:ActiveProcessorCount=4','--enable-native-access=io.questdb',
        '--add-opens=java.base/java.lang=io.questdb','--add-opens=java.base/java.lang.reflect=io.questdb',
        '--add-opens=java.base/java.nio=io.questdb','--add-opens=java.base/java.time.zone=io.questdb',
        '--add-exports=java.base/jdk.internal.vm=io.questdb','-p',"`"$jar`"",'-m','io.questdb/io.questdb.ServerMain','-d',"`"$run`"")
    $stamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffffffZ')
    $process = Start-Process -FilePath $Java -ArgumentList $arguments -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput (Join-Path $run "stdout-$stamp.log") -RedirectStandardError (Join-Path $run "stderr-$stamp.log")
    Set-Content -Encoding Ascii (Join-Path $run 'java.pid') $process.Id
} else {
    $bin = Join-Path $toolsPath 'bin'
    $data = Join-Path $run 'data'
    if ($Stop) {
        $mode = if ($Immediate) { 'immediate' } else { 'fast' }
        Invoke-Checked "$bin/pg_ctl.exe" @('stop','-D',$data,'-m',$mode,'-w')
        return
    }
    if ((Get-NetTCPConnection -State Listen -LocalPort 55430 -ErrorAction SilentlyContinue)) {
        throw 'The TimescaleDB test port 55430 is already in use'
    }
    if ($Restart) {
        if (!(Test-Path -LiteralPath (Join-Path $data 'PG_VERSION'))) { throw 'No existing, isolated cluster' }
        Start-TestPostgres "$bin/pg_ctl.exe" $data
        return
    }
    if (Test-Path -LiteralPath $run) { throw 'Choose a fresh label' }
    New-Item -ItemType Directory $run | Out-Null
    $passwordFile = Join-Path $run 'lab-key'
    $secret = [guid]::NewGuid().ToString('N')
    Set-Content -Encoding Ascii -LiteralPath $passwordFile -Value $secret
    try {
        Invoke-Checked "$bin/initdb.exe" @('-D',$data,'-U','parity_history','--auth=scram-sha-256',"--pwfile=$passwordFile",'--encoding=UTF8','--locale=C')
        $config = Join-Path $data 'postgresql.conf'
        Add-Content -LiteralPath $config -Value (Get-Content (Join-Path $PSScriptRoot 'timescale.conf'))
        Add-Content -LiteralPath $config -Value 'port = 55430'
        Start-TestPostgres "$bin/pg_ctl.exe" $data
        Write-Output 'Fresh test cluster initialized at localhost:55430. Use lab-key for this disposable cluster.'
    } finally {
        $secret = $null
    }
}
