$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
$run='replay-'+[Guid]::NewGuid().ToString('N').Substring(0,10)
$topic='energy-'+$run
try{
  docker compose --profile stream build flink
  if($LASTEXITCODE -ne 0){throw 'Flink build failed'}
  docker compose --profile stream up -d --wait kafka
  if($LASTEXITCODE -ne 0){throw 'Broker startup failed'}
  docker compose --profile worker run --rm --no-deps -e ENERGY_RUN=$run -e ENERGY_TOPIC=$topic worker python -m app.replay produce
  if($LASTEXITCODE -ne 0){throw 'Producer failed'}
  docker compose --profile stream run --rm --no-deps -e ENERGY_RUN=$run -e ENERGY_TOPIC=$topic flink
  if($LASTEXITCODE -ne 0){throw 'Flink execution failed'}
  docker compose --profile worker run --rm --no-deps -e ENERGY_RUN=$run -e ENERGY_TOPIC=$topic worker python -m app.replay verify
  if($LASTEXITCODE -ne 0){throw 'Replay reconciliation failed'}
}finally{docker compose --profile stream stop kafka;Pop-Location}