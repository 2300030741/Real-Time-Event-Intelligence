$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
function Run-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed: $args" }
}
Run-Docker compose --profile demo stop producer
try {
    Run-Docker compose stop kafka-2
    Run-Docker compose exec -T api python scripts/fault_probe.py send broker
    Run-Docker compose exec -T api python scripts/fault_probe.py verify broker
} finally {
    Run-Docker compose start kafka-2
}
try {
    Run-Docker compose stop spark-worker
    Run-Docker compose exec -T api python scripts/fault_probe.py send executor
} finally {
    Run-Docker compose up -d spark-worker
}
Run-Docker compose exec -T api python scripts/fault_probe.py verify executor
Run-Docker compose exec -T api python scripts/cluster_check.py
New-Item -ItemType Directory -Force reports | Out-Null
foreach ($name in @('failure-broker.json','failure-executor.json','cluster.json')) {
    Run-Docker compose cp "api:/data/paper/reports/$name" "reports/$name"
}
