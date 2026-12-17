param(
    [string]$Key = 'order-001',
    [string]$EventJson
)

$ErrorActionPreference = 'Stop'

if ([string]::IsNullOrWhiteSpace($Key) -or $Key.Contains(':') -or $Key.Contains("`n") -or $Key.Contains("`r")) {
    throw "Key must be non-empty and cannot contain ':', carriage returns, or newlines."
}

if (-not $PSBoundParameters.ContainsKey('EventJson')) {
    $EventJson = @'
{
  "eventId": "event-001",
  "orderId": "order-001",
  "customerId": "customer-001",
  "amount": 149.99,
  "timestamp": "2026-12-17T12:00:00Z"
}
'@
}

try {
    $eventObject = ConvertFrom-Json -InputObject $EventJson -AsHashtable
    $payload = ConvertTo-Json -InputObject $eventObject -Depth 100 -Compress
}
catch {
    throw "EventJson must contain valid JSON: $($_.Exception.Message)"
}

$repositoryRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repositoryRoot
try {
    $endOffsetOutput = @(
        & docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh `
            --bootstrap-server localhost:9092 `
            --topic orders `
            --partitions 0,1,2 `
            --time -1
    )
    if ($LASTEXITCODE -ne 0) {
        throw "Could not read the current end offsets for topic 'orders' (exit code $LASTEXITCODE). Run initialize-topics.ps1 first."
    }

    $startOffsets = @{}
    foreach ($line in $endOffsetOutput) {
        if ([string]$line -match '^orders:(\d+):(\d+)\s*$') {
            $startOffsets[[int]$Matches[1]] = [long]$Matches[2]
        }
    }
    if ($startOffsets.Count -ne 3) {
        throw "Could not parse end offsets for all three 'orders' partitions. Output: $($endOffsetOutput -join ' | ')"
    }

    $record = "${Key}:$payload"
    $record | & docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh `
        --bootstrap-server localhost:9092 `
        --topic orders `
        --reader-property parse.key=true `
        --reader-property key.separator=:
    if ($LASTEXITCODE -ne 0) {
        throw "Could not publish the event to topic 'orders' (exit code $LASTEXITCODE)."
    }

    $expectedSuffix = "${Key}:$payload"
    $matchedRecord = $null
    foreach ($partition in 0..2) {
        $consumed = @(
            & docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
                --bootstrap-server localhost:9092 `
                --topic orders `
                --partition $partition `
                --offset $startOffsets[$partition] `
                --max-messages 1000 `
                --timeout-ms 3000 `
                --formatter-property print.key=true `
                --formatter-property print.partition=true `
                --formatter-property print.offset=true `
                --formatter-property key.separator=: 2>&1
        )
        if ($LASTEXITCODE -ne 0) {
            throw "Could not consume from topic 'orders' partition $partition (exit code $LASTEXITCODE). Output: $($consumed -join ' | ')"
        }

        foreach ($line in $consumed) {
            $lineText = [string]$line
            if ($lineText.EndsWith($expectedSuffix, [StringComparison]::Ordinal)) {
                $matchedRecord = $lineText
                break
            }
        }
        if ($matchedRecord) {
            break
        }
    }
    if (-not $matchedRecord) {
        throw "The consumed record did not match the published key and payload."
    }

    if ($matchedRecord -notmatch '^Partition:(\d+):Offset:(\d+):') {
        throw "Could not parse partition and offset from the consumer output: $matchedRecord"
    }
    $partition = [int]$Matches[1]
    $offset = [long]$Matches[2]
    if (-not $startOffsets.ContainsKey($partition) -or $offset -lt $startOffsets[$partition]) {
        throw "Consumed record metadata did not match the expected partition and offset: $matchedRecord"
    }

    Write-Host "Verified consumed record:"
    Write-Host "  Topic: orders"
    Write-Host "  Partition: $partition"
    Write-Host "  Offset: $offset"
    Write-Host "  Key: $Key"
    Write-Host "  Payload: $payload"
}
finally {
    Pop-Location
}
