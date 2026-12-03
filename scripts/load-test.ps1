# Load test: ramps the simulator through target rates and records what the system achieved per step.
# Needs the stack, ingest, consumer(s) and mapapi running, and a browser on http://127.0.0.1:8090 for
# freshness samples. Disk: about 1 GB of rows per 10 minutes at 10k/s.
# Usage: .\scripts\load-test.ps1 [-Rates 2000,5000] [-StepSeconds 60] [-FinalSeconds 0]
param(
    [int[]]$Rates = @(1000, 2500, 5000, 7500, 10000),
    [int]$StepSeconds = 180,
    [int]$FinalSeconds = 600, # sustained run at the last rate; 0 to skip
    [int]$Vehicles = 1000,
    [int]$PerProcess = 4000   # pings/s per simulator process
)
. "$PSScriptRoot\common.ps1"
$runDir = New-RunDir 'load'

function Format-Value($Value, [string]$Format) { if ($null -eq $Value) { 'n/a' } else { $Format -f $Value } }

function Get-ProcessCpu {
    $cpu = @{}
    foreach ($n in 'ingest', 'consumer', 'mapapi', 'python') {
        $cpu[$n] = (Get-Process $n -ErrorAction SilentlyContinue | Measure-Object -Property CPU -Sum).Sum
    }
    return $cpu
}

function Invoke-Step([int]$Rate, [int]$Seconds, [string]$Label) {
    $procs = [math]::Max(1, [math]::Ceiling($Rate / $PerProcess))
    $chunk = [math]::Ceiling($Vehicles / $procs)
    $sims = for ($p = 0; $p -lt $procs; $p++) {
        Start-Simulator @('--vehicles', [math]::Min($chunk, $Vehicles - $p * $chunk), '--first-vehicle', (1 + $p * $chunk),
            '--rate', ($Rate / $Vehicles), '--duration', $Seconds, '--workers', 6) $runDir "$Rate-$Label-$p"
    }
    # Sample CPU and container stats while the load runs, from 10 s in to 10 s before the end.
    Start-Sleep -Seconds 10
    $cpu0 = Get-ProcessCpu; $t0 = Get-Date
    Start-Sleep -Seconds ([math]::Max(5, $Seconds - 20))
    $cpu1 = Get-ProcessCpu
    $elapsed = ((Get-Date) - $t0).TotalSeconds
    $stats = Invoke-Native docker stats --no-stream --format '{{.Name}}={{.CPUPerc}}={{.MemUsage}}' |
        ForEach-Object { $_ -replace 'fleet-stream-', '' -replace '-1=', '=' }
    $sims | ForEach-Object { $_.WaitForExit() }

    $w = '[{0}s]' -f [math]::Min($Seconds - 10, 120)
    $p95 = { param($m) Format-Value (Invoke-PromQuery "histogram_quantile(0.95, sum by (le) (rate(${m}_bucket$w)))") '{0:N2}s' }
    [pscustomobject]@{
        Step       = $Label
        Target     = $Rate
        Simulators = $procs
        Ingest     = Format-Value (Invoke-PromQuery "sum(rate(ingest_pings_total{result=`"accepted`"}$w))") '{0:N0}'
        Stored     = Format-Value (Invoke-PromQuery "sum(rate(consumer_records_total{result=`"inserted`"}$w))") '{0:N0}'
        LagMax     = Format-Value (Invoke-PromQuery "max_over_time(($LagExpr)$($w.TrimEnd(']')):5s])") '{0:N0}'
        LagEnd     = Format-Value (Invoke-PromQuery $LagExpr) '{0:N0}'
        StoreP95   = & $p95 'consumer_ping_to_store_seconds'
        SendP95    = & $p95 'mapapi_ping_to_send_seconds'
        FreshP95   = & $p95 'map_freshness_seconds'
        AlertP95   = & $p95 'alert_latency_seconds'
        Memory     = ($stats | ForEach-Object { $n, $c, $m = $_ -split '='; '{0}={1}' -f $n, ($m -split ' /')[0] }) -join ' '
        DockerCpu  = ($stats | ForEach-Object { $n, $c, $m = $_ -split '='; '{0}={1}' -f $n, $c }) -join ' '
        HostCpu    = ($cpu1.Keys | Where-Object { $cpu1[$_] } | ForEach-Object { '{0}={1:N0}%' -f $_, (100 * ($cpu1[$_] - [double]$cpu0[$_]) / $elapsed) }) -join ' '
    }
}

$steps = @($Rates | ForEach-Object { @{ Rate = $_; Seconds = $StepSeconds; Label = 'ramp' } })
if ($FinalSeconds -gt 0) { $steps += @{ Rate = $Rates[-1]; Seconds = $FinalSeconds; Label = 'sustained' } }

$results = foreach ($s in $steps) {
    Write-Output ("{0:HH:mm:ss} {1} {2}/s for {3}s" -f (Get-Date), $s.Label, $s.Rate, $s.Seconds) | Out-Host
    $res = Invoke-Step $s.Rate $s.Seconds $s.Label
    $res | Format-List | Out-String | Out-Host
    $res
}

$md = @('| Step | Target/s | Sims | Ingest/s | Stored/s | Peak lag | Lag at end | Store p95 | Send p95 | Freshness p95 | Alert p95 |',
        '|---|---|---|---|---|---|---|---|---|---|---|')
$md += $results | ForEach-Object { "| $($_.Step) | $($_.Target) | $($_.Simulators) | $($_.Ingest) | $($_.Stored) | $($_.LagMax) | $($_.LagEnd) | $($_.StoreP95) | $($_.SendP95) | $($_.FreshP95) | $($_.AlertP95) |" }
$md += ''
$md += $results | ForEach-Object { "- $($_.Step) $($_.Target)/s: memory $($_.Memory); docker CPU $($_.DockerCpu); host CPU $($_.HostCpu)" }
$md | Set-Content -Encoding utf8 (Join-Path $runDir 'results.md')
Write-Output "results: $(Join-Path $runDir 'results.md')"
