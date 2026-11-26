param(
    [Parameter(Mandatory)] [string] $Binary,
    [string] $Prefix = 'after',
    [string] $Certificate = 'target/phase-2e/loopback.pem',
    [string] $PrivateKey = 'target/phase-2e/loopback-key.pem',
    [string] $OutputDirectory = 'target/phase-2e',
    [ValidateRange(1,5)] [int] $Repeats = 2,
    [switch] $Extended
)
$ErrorActionPreference = 'Stop'
$base = @('benchmark','--cert',$Certificate,'--key',$PrivateKey)
function Invoke-GatewaySample([string] $Label,[string[]] $Options) {
    try {
        & (Join-Path $PSScriptRoot 'measure-gateway.ps1') -Name "$Prefix-$Label" -Binary $Binary -LogDirectory $OutputDirectory -Workload ($base + $Options)
        "SAVED $Prefix-$Label" | Tee-Object (Join-Path $OutputDirectory 'matrix.log') -Append
    } catch {
        "FAILED $Prefix-$Label $($_.Exception.Message)" | Tee-Object (Join-Path $OutputDirectory 'matrix.log') -Append
    }
}
foreach ($run in 1..$Repeats) {
    Invoke-GatewaySample "10k-$run" @('--clients','100','--rate','10000','--observations','16000','--adaptive')
    Invoke-GatewaySample "sparse-$run" @('--clients','100','--rate','100000','--observations','100000','--hot-percent','0','--adaptive')
    Invoke-GatewaySample "50k-$run" @('--clients','100','--rate','50000','--observations','50000','--mixed','--adaptive')
    Invoke-GatewaySample "100k-$run" @('--clients','100','--rate','100000','--observations','100000','--mixed','--adaptive')
    Invoke-GatewaySample "burst-$run" @('--clients','100','--rate','500000','--observations','125000','--mixed','--adaptive')
    Invoke-GatewaySample "5000-$run" @('--clients','5000','--rate','10000','--observations','2000','--subscriptions','199','--adaptive')
}
if ($Extended) {
    Invoke-GatewaySample '1000' @('--clients','1000','--rate','10000','--observations','5000','--subscriptions','50','--adaptive')
    Invoke-GatewaySample '10000' @('--clients','10000','--rate','10000','--observations','1000','--subscriptions','10','--adaptive')
    Invoke-GatewaySample 'slow' @('--clients','100','--rate','10000','--observations','12000','--mixed','--adaptive','--slow')
    Invoke-GatewaySample 'stalled' @('--clients','100','--rate','10000','--observations','12000','--mixed','--adaptive','--stall')
    foreach ($window in @(0,1,2,5,10,20)) {
        Invoke-GatewaySample "window-$window" @('--clients','100','--rate','10000','--observations','16000','--mixed','--window-ms',"$window")
    }
    Invoke-GatewaySample 'window-adaptive' @('--clients','100','--rate','10000','--observations','16000','--mixed','--adaptive')
}
