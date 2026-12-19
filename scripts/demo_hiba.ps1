param(
    [switch]$Streaming
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
Push-Location $repo
try {
    $python = (Resolve-Path .\.venv\Scripts\python.exe).Path
    $env:PYSPARK_PYTHON = $python
    $env:SPARK_LOCAL_IP = '127.0.0.1'
    $env:PYTHONPATH = $repo
    $env:GX_ANALYTICS_ENABLED = 'false'
    if (-not $env:MP_LAKEHOUSE_ROOT) { $env:MP_LAKEHOUSE_ROOT = 'data/hiba-demo/lakehouse' }
    if (-not $env:MP_CHECKPOINTS) { $env:MP_CHECKPOINTS = 'data/hiba-demo/checkpoints' }
    if (-not $env:MP_HISTORICAL_CHECKPOINT_PATH) {
        $env:MP_HISTORICAL_CHECKPOINT_PATH = 'data/checkpoints/historical'
    }
    function Invoke-MarketPulsePython {
        & $python -X utf8 @args
        if ($LASTEXITCODE -ne 0) { throw "MarketPulse Python exit code $LASTEXITCODE" }
    }
    Invoke-MarketPulsePython -m lakehouse.historical
    if ($Streaming) {
        if (-not $env:MP_NIFI_SPOOL) { throw 'Set MP_NIFI_SPOOL to the isolated NiFi outbox mount' }
        if (-not $env:MP_KAFKA_BOOTSTRAP_SERVERS) { $env:MP_KAFKA_BOOTSTRAP_SERVERS = 'localhost:19092' }
        Invoke-MarketPulsePython tests/integration/nifi/check_flow.py
        Invoke-MarketPulsePython -m lakehouse.streaming --available-now
    }
    Invoke-MarketPulsePython -m quality.validate
} finally {
    Pop-Location
}
