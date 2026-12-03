# Helpers shared by the PowerShell scripts. Dot-source it: . "$PSScriptRoot\common.ps1"
$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $PSScriptRoot
$LagExpr = 'sum(sum by (redpanda_partition) (redpanda_kafka_max_offset{redpanda_topic="gps.pings"}) - sum by (redpanda_partition) (redpanda_kafka_consumer_group_committed_offset{redpanda_group="fleet-consumer",redpanda_topic="gps.pings"}))'

function New-RunDir([string]$Prefix) {
    $dir = Join-Path $Root ("tmp\{0}-{1:yyyyMMdd-HHmmss}" -f $Prefix, (Get-Date))
    New-Item -ItemType Directory -Force $dir | Out-Null
    return $dir
}

# Runs a native command, judged by its exit code: Windows PowerShell 5.1 turns stderr output (which
# docker writes progress to) into a terminating error under ErrorActionPreference Stop.
function Invoke-Native([string]$Exe) {
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $out = & $Exe @args 2>$null } finally { $ErrorActionPreference = $saved }
    if ($LASTEXITCODE -ne 0) { throw "$Exe $args failed with exit code $LASTEXITCODE" }
    return $out
}

function Invoke-Compose { Invoke-Native docker compose @args | Out-Null }

# Total lag of the fleet-consumer group, or -1 while unknown.
function Get-Lag {
    try { $line = Invoke-Native docker exec fleet-stream-redpanda-1 rpk group describe fleet-consumer | Select-String 'TOTAL-LAG' }
    catch { return -1 } # Redpanda restarting
    if ($line) { return [int64](($line.ToString() -split '\s+')[-1]) }
    return -1
}

function Wait-LagZero {
    do { Restart-ExitedConsumers | Out-Null; Start-Sleep -Seconds 1 } while ((Get-Lag) -ne 0)
}

# First value of a PromQL instant query, or $null.
function Invoke-PromQuery([string]$Expr) {
    $r = Invoke-RestMethod -Uri ("http://localhost:9090/api/v1/query?query=" + [uri]::EscapeDataString($Expr))
    if ($r.data.result.Count -eq 0) { return $null }
    $v = [double]$r.data.result[0].value[1]
    if ([double]::IsNaN($v)) { return $null }
    return $v
}

# Starts bin\<Name>.exe from the repository root with extra environment variables.
function Start-FleetService([string]$Name, [string]$LogDir, [hashtable]$Env = @{}) {
    if (-not (Test-Path (Join-Path $Root "bin\$Name.exe"))) { throw "build it first: go build -o bin\$Name.exe .\cmd\$Name" }
    foreach ($k in $Env.Keys) { Set-Item "env:$k" $Env[$k] }
    try {
        $log = Join-Path $LogDir ("{0}-{1:HHmmss}-{2}" -f $Name, (Get-Date), (Get-Random -Maximum 1000))
        $p = Start-Process -FilePath (Join-Path $Root "bin\$Name.exe") -WorkingDirectory $Root -WindowStyle Hidden `
            -PassThru -RedirectStandardError "$log.log" -RedirectStandardOutput "$log.out"
        $null = $p.Handle # keeps ExitCode readable after the process exits
        return $p
    } finally {
        foreach ($k in $Env.Keys) { Remove-Item "env:$k" -ErrorAction SilentlyContinue }
    }
}

function Start-Simulator([string[]]$Arguments, [string]$LogDir, [string]$Label) {
    Start-Process -FilePath py -ArgumentList (@('-3.14', '-m', 'fleet_sim') + $Arguments) `
        -WorkingDirectory (Join-Path $Root 'simulator') -WindowStyle Hidden -PassThru `
        -RedirectStandardError (Join-Path $LogDir "sim-$Label.log") -RedirectStandardOutput (Join-Path $LogDir "sim-$Label.out")
}

# Consumers under supervision: one that exits is restarted, as a service manager would.
$script:Supervised = @{}
$script:ConsumerEnv = @{}
$script:ConsumerLogDir = $null

function Start-Consumer([int]$I) {
    $vars = @{ CONSUMER_METRICS_ADDR = "127.0.0.1:$(9101 + $I)"; CONSUMER_PPROF_ADDR = "127.0.0.1:$(6071 + $I)" }
    foreach ($k in $script:ConsumerEnv.Keys) { $vars[$k] = $script:ConsumerEnv[$k] }
    $script:Supervised[$I] = Start-FleetService consumer $script:ConsumerLogDir $vars
}

function Start-Consumers([int]$Count, [string]$LogDir, [hashtable]$Env = @{}) {
    Get-Process consumer -ErrorAction SilentlyContinue | Stop-Process -Force
    $script:Supervised = @{}
    $script:ConsumerEnv = $Env
    $script:ConsumerLogDir = $LogDir
    for ($i = 0; $i -lt $Count; $i++) { Start-Consumer $i }
}

# Restarts consumers that exited; returns how many.
function Restart-ExitedConsumers {
    $n = 0
    foreach ($i in @($script:Supervised.Keys)) {
        if ($script:Supervised[$i].HasExited) {
            Write-Output ("{0:HH:mm:ss}   consumer {1} exited ({2}); restarting" -f (Get-Date), $i, $script:Supervised[$i].ExitCode) | Out-Host
            Start-Consumer $i
            $n++
        }
    }
    return $n
}

function Wait-Supervised([int]$Seconds) {
    $end = (Get-Date).AddSeconds($Seconds)
    $n = 0
    while ((Get-Date) -lt $end) { $n += Restart-ExitedConsumers; Start-Sleep -Milliseconds 300 }
    return $n
}
