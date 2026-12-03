# Failure drills: for each, run the simulator with an ack log, cause the failure, restore it, wait for
# lag 0, and check every acknowledged ping is stored exactly once.
# Needs the stack, and ingest and mapapi running from bin\. Consumers are started and supervised here.
# Usage: .\scripts\drills.ps1 [-Only postgres-outage,redis-restart]
param(
    [string[]]$Only = @(),
    [int]$Vehicles = 1000,
    [double]$Rate = 1,
    [int]$Seconds = 90
)
. "$PSScriptRoot\common.ps1"
$runDir = New-RunDir 'drills'

function Get-DlqRecords {
    $last = Invoke-Native docker exec fleet-stream-redpanda-1 rpk topic describe gps.pings.dlq -p | Select-Object -Last 1
    return [int64](($last -split '\s+') | Where-Object { $_ -ne '' } | Select-Object -Last 1)
}

# Name, consumers, how to break it, outage seconds, how to restore it.
$drills = @(
    @{ Name = 'consumer-kill'; Consumers = 1; Outage = 5; Break = { Stop-Process -Id $script:Supervised[0].Id -Force }; Restore = {} },
    @{ Name = 'one-of-three'; Consumers = 3; Outage = 30; Break = { Stop-Process -Id $script:Supervised[1].Id -Force; $script:Supervised.Remove(1) }; Restore = { Start-Consumer 1 } },
    @{ Name = 'ingest-kill'; Consumers = 1; Outage = 5; Break = { Get-Process ingest | Stop-Process -Force }; Restore = { Start-FleetService ingest $runDir | Out-Null } },
    @{ Name = 'redpanda-restart'; Consumers = 1; Outage = 0; Break = { Invoke-Compose restart redpanda }; Restore = {} },
    @{ Name = 'postgres-outage'; Consumers = 1; Outage = 30; Break = { Invoke-Compose stop timescaledb }; Restore = { Invoke-Compose start timescaledb } },
    @{ Name = 'redis-restart'; Consumers = 1; Outage = 0; Break = { Invoke-Compose restart redis }; Restore = {} },
    @{ Name = 'mapapi-restart'; Consumers = 1; Outage = 3; Break = { Get-Process mapapi | Stop-Process -Force }; Restore = { Start-FleetService mapapi $runDir | Out-Null } },
    @{ Name = 'poison-record'; Consumers = 1; Outage = 0; Break = { 'not json' | docker exec -i fleet-stream-redpanda-1 rpk topic produce gps.pings -k junk | Out-Null }; Restore = {} }
)
if ($Only.Count -gt 0) { $drills = $drills | Where-Object { $Only -contains $_.Name } }

$rows = @()
foreach ($d in $drills) {
    Write-Output ("{0:HH:mm:ss} === {1}" -f (Get-Date), $d.Name)
    Start-Consumers $d.Consumers $runDir
    Start-Sleep -Seconds 5

    $ackLog = Join-Path $runDir "acks-$($d.Name).txt"
    $dlqBefore = Get-DlqRecords
    $sim = Start-Simulator @('--vehicles', $Vehicles, '--rate', $Rate, '--duration', $Seconds, '--ack-log', $ackLog, '--max-attempts', 30) $runDir $d.Name

    Wait-Supervised 20 | Out-Null
    & $d.Break
    Wait-Supervised $d.Outage | Out-Null
    & $d.Restore
    Write-Output ("{0:HH:mm:ss}   broken for {1} s, restored" -f (Get-Date), $d.Outage)

    while (-not $sim.HasExited) { Restart-ExitedConsumers | Out-Null; Start-Sleep -Milliseconds 500 }
    Wait-LagZero

    $result = 'passed'
    try { & "$PSScriptRoot\verify.ps1" -AckLog $ackLog | Out-File -Encoding utf8 (Join-Path $runDir "verify-$($d.Name).txt") }
    catch { $result = 'FAILED' }
    $rows += [pscustomobject]@{
        Drill        = $d.Name
        Verification = $result
        DeadLettered = (Get-DlqRecords) - $dlqBefore
        Simulator    = ((Get-Content (Join-Path $runDir "sim-$($d.Name).log") -Tail 1) -replace '^done in ', '')
    }
    $rows[-1] | Format-List | Out-String | Write-Output
}

$md = @('| Drill | Verification | Dead-lettered | Simulator |', '|---|---|---|---|')
$md += $rows | ForEach-Object { "| $($_.Drill) | $($_.Verification) | $($_.DeadLettered) | $($_.Simulator) |" }
$md | Set-Content -Encoding utf8 (Join-Path $runDir 'results.md')
$md | Write-Output
Write-Output "logs: $runDir"
if ($rows.Verification -contains 'FAILED') { exit 1 }
