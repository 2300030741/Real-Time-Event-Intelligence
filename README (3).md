# Verification evidence

- `test-summary.json`: latest result for each of 60 distinct automated tests, with supporting XML reports.
- `e2e.json`: actual ingestion, validation, deduplication, finalized Gold, late events, DLQ and driver restart/replay.
- `failure-broker.json`, `failure-executor.json`: real interruption and reconciliation checks.
- `physical-benchmark.json`: finite 1,000-record real workload and exact reconciliation, not sustainable capacity.
- `cluster.json`: actual broker replication and Spark topology.
- `dashboard.json`: populated live dashboard and native SQL acceptance.
- `visual-reconciliation.json`, `visual-source-recovery.json`: complete named visual-dataset reconciliation.
- `dlq-reconciliation.json`: committed DLQ records equal quarantined source coordinates after a post-commit fault.
- `docker-workloads.json`: only project containers running; other workloads stopped without deleting stored data.
- `source-documents.json`: source-document preservation check.
- `research-simulation.json`: modeled results; never substitute these for physical performance measurements.

See `../VERIFICATION.md` for test scope and limits. Large source payloads belong in `../data/`. Runtime tables, checkpoints and metrics belong in Docker's persistent data volume.
