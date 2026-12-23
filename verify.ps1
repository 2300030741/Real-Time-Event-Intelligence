$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
function Run-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: $args" }
}
Run-Docker compose config --quiet
Run-Docker compose --profile demo stop producer
Run-Docker compose stop pipeline spark-worker spark-master
try {
    Run-Docker compose run --rm --no-deps tests python -m pytest -q tests --junitxml=/data/paper/reports/pytest.xml
} finally {
    Run-Docker compose up -d spark-master spark-worker pipeline
}
Run-Docker compose exec -T api python scripts/wait_ready.py
Run-Docker compose exec -T api python scripts/e2e.py initial
Run-Docker compose restart pipeline
Run-Docker compose exec -T api python scripts/e2e.py replay
New-Item -ItemType Directory -Force reports | Out-Null
Run-Docker compose cp api:/data/paper/reports/e2e.json reports/e2e.json
Run-Docker compose cp api:/data/paper/reports/pytest.xml reports/pytest.xml
Write-Host 'Verification passed. Evidence saved in reports/.'
