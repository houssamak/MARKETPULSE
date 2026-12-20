# Charger avec . .\scripts\analytics_env.ps1 depuis la racine.
$repo = Split-Path -Parent $PSScriptRoot
$env:PYSPARK_PYTHON = (Resolve-Path (Join-Path $repo '.venv\Scripts\python.exe') -ErrorAction Stop).Path
$env:SPARK_HOME = (Resolve-Path (Join-Path $repo '.venv\Lib\site-packages\pyspark') -ErrorAction Stop).Path
$env:JAVA_HOME = Split-Path (Split-Path (Get-Command java.exe -ErrorAction Stop).Source)
$env:PYTHONPATH = $repo
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:GX_ANALYTICS_ENABLED = 'false'
$env:MLFLOW_ENABLE_TELEMETRY = 'false'
$env:MLFLOW_DISABLE_AGENT_HINT = '1'
$env:PYSPARK_SUBMIT_ARGS = '--driver-memory 2g --conf spark.ui.showConsoleProgress=false --conf spark.databricks.delta.snapshotPartitions=2 pyspark-shell'
