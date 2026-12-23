# Evaluation workflow

The unchanged paper distinguishes a controlled simulation from physical-cluster measurements. The project preserves that separation.

## Controlled model

Run `python -m research.evaluate` in the project image. The default campaign uses:

- Three one-million-record quality runs, seeds 1–3, malformed/duplicate/late probabilities of 2%/1.5%/1%.
- Five performance seeds, a five-second trigger, 32 partitions, a one-million-record cap and a ten-minute watermark.
- The stated micro-batch service model, fixed 0.5-second overhead, 9,000-event per-core reference rate and 0.02 executor coordination penalty.
- Latency load points from 10,000 to 150,000 events/s; 1, 2, 4, 8 and 16 executor configurations; 1,200-second sustained-capacity searches.
- Naive-baseline validation-cost sensitivity, trigger sensitivity, skew sensitivity, watermark sensitivity and illustrative executor cost.
- One hundred crash injections in each of the before-write, during-write and after-commit phases, with atomic batch-ID and plain-append sink behavior.
- Assumed 25-second driver restart, 12-second broker restart and executor-loss retry scenarios.

Outputs are labeled `simulation`. They exercise the stated model and correctness mechanisms rather than Spark/Kafka internals. The original simulator source was not attached, so independent results should not be forced to match published digits.

## Physical checks

`tests/test_spark.py` uses real Spark and Delta writes to check interrupted writes, source-coordinate replay, bounded ID expiry, late-event preservation, exact distinct users, finalized watermarks, native Spark SQL and Delta versioned reads.

`scripts/e2e.py` checks the actual Kafka → bronze → silver/quarantine → gold/DLQ path. The replay stage uses a still-active ID; expired IDs are intentionally eligible for re-admission under the paper's bounded deduplication semantics. Consumers inspect committed Kafka transactions.

`scripts/benchmark.py` submits a finite workload, reconciles expected IDs, and records observed completion rates plus measured batch commit-latency quantiles. Finite completion rate includes producer pacing and polling and must not be described as maximum sustained capacity.

`research/compare.py` reprocesses captured bronze data through the proposed validation and deduplication path and a deliberately naive parser. It records admitted malformed records, silent baseline loss and duplicate IDs, then replays a plain Parquet append to demonstrate duplicate output without a transaction-aware sink. It is a physical static comparison, not a streaming capacity result.

For a full capacity campaign, vary offered load and worker count, keep the schema/seed/partitions/window fixed, allow warm-up, and collect p50/p95/p99 commit latency, lag, batch durations, state size, CPU/memory/network and checkpoint/commit timing. Hardware must be provisioned for each executor configuration. Do not copy model-derived throughput values into measured results.

## Reliability boundaries

Kafka replication is three with minimum ISR two. Losing one broker should preserve availability after leader election; losing two brokers removes controller quorum and is expected to stop writes. Correctness requires persistent Kafka data, Delta tables and checkpoints.

The DLQ relay fences old producers with a stable transactional ID. Each output batch and its latest committed batch marker are in the same transaction. Recovery reads markers with `read_committed` and suppresses an already committed batch before Spark advances its checkpoint. Consumers must use `read_committed`; deleting the marker topic or reusing a checkpoint identity for a new dataset invalidates this guarantee.

No cross-table transaction or exactly-once external webhook side effect is claimed. Local notifications have stable keys and cooldowns; webhook receivers should honor the idempotency key.

## Local development runtime

The development Compose stack uses one two-core executor, 512 MB Spark heaps and JVM tier-1 compilation to fit a small Docker allocation. Kafka controller/session and Spark heartbeat timeouts are extended for slow cold starts. These choices are runtime accommodations, not paper performance measurements. DLQ connection recovery restarts only its relay query from the same checkpoint, with at most three query restarts before failing the driver.

The current populated lake includes a partial earlier seed and its repaired successor. Use `reports/visual-reconciliation.json` to verify the named visual dataset; aggregate lake row counts are not a clean single-run quality experiment. Commit latency includes time spent queued during a stopped pipeline.
