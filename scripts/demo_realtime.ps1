param(
    [ValidateSet('Setup', 'Replay', 'Live', 'Drain', 'Follow', 'Publish', 'Verify')]
    [string]$Mode = 'Setup',
    [string]$ReplayFile = 'data/replay/soutenance-window.jsonl',
    [double]$Speed = 120,
    [string[]]$Symbols = @('AAPL', 'MSFT', 'NVDA')
)

$ErrorActionPreference = 'Stop'
$realtimeRepo = Split-Path -Parent $PSScriptRoot
Push-Location $realtimeRepo
try {
    $realtimePython = (Resolve-Path '.venv/Scripts/python.exe').Path
    function Invoke-RealtimePython {
        & $realtimePython -X utf8 @args
        if ($LASTEXITCODE -ne 0) { throw "Python exit code $LASTEXITCODE" }
    }
    function Invoke-RealtimeDocker {
        docker @args
        if ($LASTEXITCODE -ne 0) { throw "Docker exit code $LASTEXITCODE" }
    }
    switch ($Mode) {
        'Setup' {
            Invoke-RealtimeDocker compose config --quiet
            Invoke-RealtimeDocker compose --profile visualization up -d --wait --wait-timeout 300 postgres
            Invoke-RealtimeDocker compose exec -T postgres sh -c 'exec psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d marketpulse -f /docker-entrypoint-initdb.d/03-realtime.sql'
            Invoke-RealtimeDocker compose --profile transport up -d --wait --wait-timeout 600 kafka nifi
            Invoke-RealtimeDocker compose --profile analytics up -d --wait --wait-timeout 300 spark
            Invoke-RealtimeDocker compose --profile visualization up -d --wait --wait-timeout 300 superset
            Invoke-RealtimeDocker compose --profile visualization run --rm -T --no-deps --entrypoint python superset-init /opt/marketpulse/scripts/provision_realtime_dashboard.py
            Invoke-RealtimeDocker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic marketpulse.bars.v1 --partitions 1 --replication-factor 1
            Invoke-RealtimePython -m ingestion.nifi_flow
        }
        'Replay' {
            if (-not (Test-Path -LiteralPath $ReplayFile)) { throw "Replay file missing: $ReplayFile" }
            Invoke-RealtimePython -m ingestion.realtime --spool data/nifi/outbox replay $ReplayFile --speed $Speed
        }
        'Live' {
            Invoke-RealtimePython -m ingestion.realtime --spool data/nifi/outbox live --symbols @Symbols
        }
        'Drain' {
            Invoke-RealtimeDocker compose exec -T -e MP_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 spark python -m scripts.realtime_dashboard --available-now
        }
        'Follow' {
            Invoke-RealtimeDocker compose exec -e MP_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 spark python -m scripts.realtime_dashboard
        }
        'Publish' {
            Invoke-RealtimeDocker compose exec -T spark python -m scripts.publish_realtime
        }
        'Verify' {
            Invoke-RealtimePython -m scripts.verify_realtime kafka
            Invoke-RealtimeDocker compose exec -T spark python -m scripts.verify_realtime bronze
            Invoke-RealtimeDocker compose exec -T spark python -m scripts.publish_realtime --check
        }
    }
} finally {
    Pop-Location
}
