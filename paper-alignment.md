# Implementation alignment

The supplied paper and abstract are retained unchanged. This document describes implementation decisions and evidence, not edits to either source document.

| Paper requirement | Implementation |
| --- | --- |
| Kafka ingestion, replication 3, 32 partitions | Three KRaft brokers; source and DLQ topics have 32 partitions and three replicas; minimum two in-sync replicas |
| Spark executors, two cores each | Standalone Spark master and independently scalable workers; each worker has two executor cores |
| Five-second trigger, one-million offset cap | Default query configuration matches Table II |
| Ten-minute watermark, one-minute window | Default event-time configuration matches Table II |
| Invalid records quarantined | Shared explicit contract, durable quarantine Delta table, transactional Kafka DLQ |
| Timestamp normalization | Timezone required; normalized to UTC |
| Algorithm 1 bounded event-ID deduplication | Active IDs derived from silver within max previously observed event time minus retention delay; expired IDs can be admitted again |
| Valid late events remain in silver | Deduplication does not apply Spark's late-row rejection before silver |
| Algorithm 2 distinct-user set | Exact collect-set cardinality per finalized event window, alongside event count and value sum |
| Checkpoint recovery and atomic output | Persistent checkpoints; atomic Delta commits; source coordinates guard replay; transactional DLQ batch markers guard Kafka output replay |
| Spark SQL, versioned queries, dashboard | Native Spark SQL endpoint sharing the streaming application; Delta time travel; actual Streamlit dashboard |
| Operational monitoring | Measured Kafka-to-silver commit p50/p95/p99, query rates and durations, live broker-to-committed-Bronze offset lag, state-store bytes, late-drop counts, notification inbox and optional webhook routing |
| Simulation-based evaluation | Reproducible discrete-event model; naive baseline; plain-sink replay ablation; three 1M-record quality runs; 300 crash-phase injections; executor, trigger, validation-cost, skew, watermark and cost sweeps |
| Physical validation | Real Spark/Delta tests, native SQL tests, cluster acceptance and failure scripts, finite-workload benchmark and physical baseline comparison |

The paper's pseudocode and simplified listing have different duplicate keys. This implementation follows the event-ID logic of Algorithm 1 and the stated late-event retention policy. Deduplication state is derived from the authoritative silver table so it does not require an independently committed state store. Kafka source coordinates and the same committed rows form the replay record.

Delta tables commit independently. The completed pipeline converges through replay; it does not claim a single atomic transaction spanning Kafka, all Delta tables and dashboard queries. Kafka DLQ readers use `read_committed`; output and the monotonic relay batch marker commit in the same Kafka transaction. Retain checkpoints, marker topic and transactional identity together.

One worker is the resource-conscious default, corresponding to the paper's one-executor experiment. Scale to 2, 4, 8 or 16 workers while increasing `TOTAL_EXECUTOR_CORES` to twice the worker count. More workers require more host memory. All containers on one computer are a real distributed software topology but do not establish multi-host resilience or production capacity.

The simulation source implements the stated model, and its generated results are labeled simulation. Absolute results can differ from the paper's tables: the original simulator source was not included in the supplied documents. Physical measurements are separately labeled and never replaced with model output.

ML anomaly detection, regional deployment and schema-registry integration remain future directions, as in the paper.
