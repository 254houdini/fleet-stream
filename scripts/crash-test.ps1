# Crash test: runs the simulator with an ack log while hard-killing consumers (Stop-Process -Force, so
# no shutdown code runs), waits for lag 0, then verifies.
# Needs the stack, ingest running, and bin\consumer.exe.
# Usage: .\scripts\crash-test.ps1 [-Consumers 3] [-Kills 12] [-FaultCrashAfterStore 0.01]
param(
    [int]$Consumers = 1,
    [int]$Kills = 10,
    [int]$MinWait = 10,
    [int]$MaxWait = 30,
    [int]$Vehicles = 1000,
    [double]$Rate = 2,
    [int]$Count = 500000,
    # Probability of exiting right after a batch's database commit (testing only): forces replays.
    [double]$FaultCrashAfterStore = 0
)
. "$PSScriptRoot\common.ps1"

try { Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8080/healthz | Out-Null } catch { throw "ingest is not running on 127.0.0.1:8080" }
$runDir = New-RunDir 'crash'
$ackLog = Join-Path $runDir 'acks.txt'
$runStart = Get-Date

Start-Consumers $Consumers $runDir @{ CONSUMER_FAULT_CRASH_AFTER_STORE = "$FaultCrashAfterStore" }
Start-Sleep -Seconds 3
Write-Output "run dir: $runDir; simulator: $Vehicles vehicles x $Rate pings/s, $Count pings"
$sim = Start-Simulator @('--vehicles', $Vehicles, '--rate', $Rate, '--count', $Count, '--ack-log', $ackLog, '--seed', '8') $runDir 'crash'

$killed = 0
$faultExits = 0
while ($killed -lt $Kills -and -not $sim.HasExited) {
    $faultExits += Wait-Supervised (Get-Random -Minimum $MinWait -Maximum ($MaxWait + 1))
    $i = Get-Random -Minimum 0 -Maximum $Consumers
    Stop-Process -Id $script:Supervised[$i].Id -Force
    $killed++
    Write-Output ("{0:HH:mm:ss} kill {1}/{2}: consumer {3}, lag {4}" -f (Get-Date), $killed, $Kills, $i, (Get-Lag))
    Start-Sleep -Milliseconds 500
    Start-Consumer $i
}
if ($killed -lt $Kills) { Write-Warning "the simulator finished after only $killed kills; raise -Count" }

while (-not $sim.HasExited) { $faultExits += Restart-ExitedConsumers; Start-Sleep -Milliseconds 300 }
Get-Content (Join-Path $runDir 'sim-crash.log') -Tail 1
Wait-LagZero
Start-Sleep -Seconds 2

$window = [int]((Get-Date) - $runStart).TotalSeconds
$replays = Invoke-PromQuery "sum(increase(consumer_records_total{result=`"duplicate`"}[${window}s]))"
Write-Output ("lag 0. hard kills: {0}, crashes after commit: {1}, replays absorbed (approximate): {2:N0}" -f $killed, $faultExits, $replays)
& "$PSScriptRoot\verify.ps1" -AckLog $ackLog
