$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try{
  $envFile=Get-Content .env -Raw
  $owner=[regex]::Match($envFile,'CH_OWNER_PASSWORD=([^\r\n]+)').Groups[1].Value
  $reader=[regex]::Match($envFile,'CH_READER_PASSWORD=([^\r\n]+)').Groups[1].Value
  if(-not $owner -or -not $reader){throw 'Set random owner and reader credentials in .env first'}
  if($reader -notmatch '^[A-Za-z0-9_-]{16,}$'){throw 'Use a long alphanumeric reader password'}
  docker compose up -d --wait clickhouse
  if($LASTEXITCODE -ne 0){throw 'DB startup failed'}
  Get-Content sql\init.sql -Raw -Encoding UTF8|docker compose exec -T clickhouse clickhouse-client --user energy_owner --password $owner --multiquery
  if($LASTEXITCODE -ne 0){throw 'Schema failed'}
  ("CREATE USER IF NOT EXISTS energy_reader IDENTIFIED WITH sha256_password BY '"+$reader+"'; GRANT SELECT ON energy.* TO energy_reader;") | docker compose exec -T clickhouse clickhouse-client --user energy_owner --password $owner --multiquery
  if($LASTEXITCODE -ne 0){throw 'Reader provisioning failed'}
}finally{Pop-Location}