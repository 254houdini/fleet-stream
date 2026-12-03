# Verifies one run against its simulator ack log. Run after consumer lag is 0.
# Usage: .\scripts\verify.ps1 -AckLog tmp\run\acks.txt
param([Parameter(Mandatory = $true)][string]$AckLog)
. "$PSScriptRoot\common.ps1"

Invoke-Native docker cp $AckLog fleet-stream-timescaledb-1:/tmp/acks.txt | Out-Null
Get-Content (Join-Path $PSScriptRoot 'verify.sql') -Raw | docker exec -i fleet-stream-timescaledb-1 psql -U fleet -d fleet -X -q
if ($LASTEXITCODE -ne 0) { throw "verification failed" }

# Topic records beyond stored rows and dead letters are producer-side retries that were deduplicated.
function Get-TopicRecords([string]$Topic) {
    $sum = 0
    Invoke-Native docker exec fleet-stream-redpanda-1 rpk topic describe $Topic -p | Select-Object -Skip 1 | ForEach-Object {
        $cols = ($_ -split '\s+') | Where-Object { $_ -ne '' }
        if ($cols.Count -ge 6) { $sum += [int64]$cols[-1] }
    }
    return $sum
}
$records = Get-TopicRecords 'gps.pings'
$dlq = Get-TopicRecords 'gps.pings.dlq'
$rows = [int64](Invoke-Native docker exec fleet-stream-timescaledb-1 psql -U fleet -d fleet -X -tAc "select count(*) from pings")
Write-Output ("topic records={0} dead-lettered={1} rows={2} deduplicated producer retries={3}" -f $records, $dlq, $rows, ($records - $dlq - $rows))
