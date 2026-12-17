$ErrorActionPreference = 'Stop'

$repositoryRoot = Split-Path -Parent $PSScriptRoot
$expectedTopics = @(
    @{ Name = 'orders'; Partitions = 3; ReplicationFactor = 1 }
    @{ Name = 'orders.DLT'; Partitions = 3; ReplicationFactor = 1 }
    @{ Name = 'orders.replay'; Partitions = 3; ReplicationFactor = 1 }
)

Push-Location $repositoryRoot
try {
    foreach ($topic in $expectedTopics) {
        $existingTopics = @(
            & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
                --list --bootstrap-server localhost:9092
        )
        if ($LASTEXITCODE -ne 0) {
            throw "Could not list Kafka topics (exit code $LASTEXITCODE)."
        }

        if ($existingTopics -contains $topic.Name) {
            Write-Host "Topic '$($topic.Name)' already exists; leaving it unchanged."
        }
        else {
            & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
                --create `
                --if-not-exists `
                --topic $topic.Name `
                --partitions $topic.Partitions `
                --replication-factor $topic.ReplicationFactor `
                --bootstrap-server localhost:9092
            if ($LASTEXITCODE -ne 0) {
                throw "Could not create topic '$($topic.Name)' (exit code $LASTEXITCODE)."
            }
            Write-Host "Created topic '$($topic.Name)'."
        }

        $description = @(
            & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
                --describe --topic $topic.Name --bootstrap-server localhost:9092
        )
        if ($LASTEXITCODE -ne 0) {
            throw "Could not describe topic '$($topic.Name)' (exit code $LASTEXITCODE)."
        }

        $header = $description |
            Where-Object { $_ -match "^\s*Topic:\s*$([regex]::Escape($topic.Name))\s" } |
            Select-Object -First 1

        if (-not $header -or $header -notmatch 'PartitionCount:\s*(\d+).*ReplicationFactor:\s*(\d+)') {
            throw "Could not read partition count and replication factor for '$($topic.Name)'. Output: $($description -join ' | ')"
        }

        $actualPartitions = [int]$Matches[1]
        $actualReplicationFactor = [int]$Matches[2]
        if ($actualPartitions -ne $topic.Partitions -or
            $actualReplicationFactor -ne $topic.ReplicationFactor) {
            throw "Topic '$($topic.Name)' has partitions=$actualPartitions and replication-factor=$actualReplicationFactor; expected partitions=$($topic.Partitions) and replication-factor=$($topic.ReplicationFactor). Existing topics are not altered."
        }

        Write-Host "Verified '$($topic.Name)': partitions=$actualPartitions, replication-factor=$actualReplicationFactor."
    }
}
finally {
    Pop-Location
}
