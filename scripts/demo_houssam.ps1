# Exécuter depuis la racine. Chaque passage conserve sa propre démonstration.
. "$PSScriptRoot\analytics_env.ps1"
New-Item -ItemType Directory -Force -Path (Join-Path $repo 'data') -ErrorAction Stop | Out-Null
$demo = Join-Path $repo ("data\demo-" + [guid]::NewGuid().ToString("N").Substring(0, 12))
if (Test-Path -LiteralPath $demo) { throw 'Répertoire de démonstration déjà présent' }
& $env:PYSPARK_PYTHON -X utf8 -m pytest -s tests/integration/test_analytics.py --basetemp $demo
if ($LASTEXITCODE -ne 0) { throw "Échec de la démonstration ($LASTEXITCODE)" }
Write-Output "Démonstration synthétique conservée dans $demo"
Write-Output "Pour explorer les résultats dans cette session PowerShell"
Write-Output ('$env:MP_MARKET_BARS = "' + $demo + '\test_pipeline0\market_bars"')
Write-Output ('$env:MP_GOLD_ROOT = "' + $demo + '\test_pipeline0\gold"')
