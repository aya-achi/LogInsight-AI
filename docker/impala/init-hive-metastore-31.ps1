$ErrorActionPreference = 'Stop'

$composeFile = Join-Path $PSScriptRoot 'docker-compose.yml'
$envFile = Join-Path $PSScriptRoot '.env.hive-metastore-31'

if (-not (Test-Path $envFile)) {
    throw "Missing $envFile. Create it locally with HIVE_METASTORE_31_PASSWORD; do not commit it."
}

docker compose --env-file $envFile -f $composeFile up -d hive-postgres-31
if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL startup failed.' }

docker compose --env-file $envFile -f $composeFile run --rm `
  --entrypoint /opt/hive/bin/schematool `
  hive-metastore-31 -dbType postgres -initSchema
if ($LASTEXITCODE -ne 0) { throw 'Hive Metastore schema initialization failed.' }

docker compose --env-file $envFile -f $composeFile run --rm `
  --entrypoint /opt/hive/bin/schematool `
  hive-metastore-31 -dbType postgres -info
if ($LASTEXITCODE -ne 0) { throw 'Hive Metastore schema inspection failed.' }

docker compose --env-file $envFile -f $composeFile run --rm `
  --entrypoint /opt/hive/bin/schematool `
  hive-metastore-31 -dbType postgres -validate
if ($LASTEXITCODE -ne 0) { throw 'Hive Metastore schema validation failed.' }

docker compose --env-file $envFile -f $composeFile up -d hive-metastore-31
if ($LASTEXITCODE -ne 0) { throw 'Hive Metastore startup failed.' }

Write-Host 'Hive Metastore PostgreSQL initialization completed.'
