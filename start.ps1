param([switch]$SkipSeed)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose up -d --build
if ($LASTEXITCODE -ne 0) { throw 'Stack startup failed. Check that Docker Desktop is running with Linux containers.' }
docker compose exec -T api python scripts/wait_ready.py
if ($LASTEXITCODE -ne 0) { throw 'Stack readiness check failed.' }
if (-not $SkipSeed) {
    docker compose exec -T api python scripts/seed.py --count 100000 --run visual-demo
    if ($LASTEXITCODE -ne 0) { throw 'Visual dataset load failed.' }
}
Write-Host 'Dashboard: http://localhost:8501'
Write-Host 'API documentation: http://localhost:8000/docs'
Write-Host 'Optional continuous events: docker compose --profile demo up -d producer'
