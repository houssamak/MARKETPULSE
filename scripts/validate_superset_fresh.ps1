# Reproduire Superset dans une base de métadonnées jetable ; aucune table métier modifiée.
$ErrorActionPreference = 'Stop'
$auditDatabaseName = 'marketpulse_superset_repro_' + [guid]::NewGuid().ToString('N')
$auditDatabaseCreated = $false
try {
    @'
\getenv superset_user SUPERSET_DB_USER
CREATE DATABASE :"test_database" OWNER :"superset_user";
'@ | docker compose exec -T postgres sh -c 'exec psql -v ON_ERROR_STOP=1 -v test_database="$1" -U "$POSTGRES_USER" -d postgres' sh $auditDatabaseName
    if ($LASTEXITCODE -ne 0) { throw 'Creation de la base de test refusee' }
    $auditDatabaseCreated = $true
    docker compose --profile visualization run --rm -T --no-deps --env "MP_SUPERSET_REPRO_DB=$auditDatabaseName" --entrypoint sh superset-init -c 'export SQLALCHEMY_DATABASE_URI="${SQLALCHEMY_DATABASE_URI%/*}/$MP_SUPERSET_REPRO_DB"; exec /bin/sh /opt/marketpulse/superset-init.sh'
    if ($LASTEXITCODE -ne 0) { throw 'Initialisation Superset sur base neuve echouee' }
    docker compose --profile visualization run --rm -T --no-deps --env "MP_SUPERSET_REPRO_DB=$auditDatabaseName" --entrypoint sh superset-init -c 'export SQLALCHEMY_DATABASE_URI="${SQLALCHEMY_DATABASE_URI%/*}/$MP_SUPERSET_REPRO_DB"; exec python /opt/marketpulse/scripts/validate_superset.py'
    if ($LASTEXITCODE -ne 0) { throw 'Validation Superset sur base neuve echouee' }
    Write-Output 'SUPERSET_FRESH_DATABASE_VALIDATION passed'
}
finally {
    if ($auditDatabaseCreated -and $auditDatabaseName -match '^marketpulse_superset_repro_[a-f0-9]{32}$') {
        'DROP DATABASE :"test_database";' | docker compose exec -T postgres sh -c 'exec psql -v ON_ERROR_STOP=1 -v test_database="$1" -U "$POSTGRES_USER" -d postgres' sh $auditDatabaseName
        if ($LASTEXITCODE -ne 0) { Write-Warning "Base temporaire a supprimer manuellement: $auditDatabaseName" }
    }
}
