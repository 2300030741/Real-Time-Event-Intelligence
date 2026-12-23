# Real-Time Event Intelligence

An end-to-end implementation of the supplied project paper: three-broker Kafka ingestion, distributed PySpark Structured Streaming, Delta Lake, native Spark SQL and a populated analytics dashboard. The original abstract and paper are unchanged.

## Start

Use Docker Desktop with Linux containers. The default runs three Kafka brokers, one Spark master, one two-core Spark worker, the streaming driver, API and dashboard. An 8 GB Docker allocation is recommended; the configuration uses small heaps for development. The first build downloads Java, Spark and connectors.

```powershell
.\scripts\start.ps1
```

Or:

```sh
docker compose up -d --build
docker compose exec -T api python scripts/seed.py --count 100000 --run visual-new
```

Wait for the pipeline to become healthy before loading a dataset. A large seed can take several minutes on a small computer. The loader reconciles expected unique valid IDs against the actual silver table.

| Interface | Address |
| --- | --- |
| Dashboard | http://localhost:8501 |
| API / OpenAPI | http://localhost:8000/docs |
| Spark master / workers | http://localhost:18080 |
| Streaming execution UI | http://localhost:4040 |
| Kafka host listeners | localhost:19092, localhost:29092, localhost:39092 |

## What is implemented

```mermaid
flowchart LR
    Events[Synthetic or application events] --> Kafka[Kafka: 3 brokers / 32 partitions]
    Kafka --> Bronze[Bronze Delta: replayable raw events]
    Bronze --> Validate[Validate and normalize to UTC]
    Validate --> Quarantine[Quarantine Delta]
    Quarantine --> DLQ[Transactional Kafka DLQ]
    Validate --> Dedup[Watermark-bounded ID deduplication]
    Dedup --> Silver[Silver Delta: valid events including late events]
    Silver --> Windows[Watermarked one-minute aggregation]
    Windows --> Gold[Gold Delta: exact counts and distinct users]
    Silver --> SQL[Native Spark SQL]
    Gold --> SQL
    SQL --> Dashboard[Streamlit analytics]
```

- Kafka replication factor three, minimum two in-sync replicas, producer idempotence and `acks=all`.
- Five-second triggers, a one-million-record offset cap, a ten-minute watermark and one-minute windows.
- Explicit event schema, reasoned quarantine, UTC normalization and retention of valid late events in silver.
- Event-ID deduplication within the retention horizon, following Algorithm 1. An ID can reappear after expiry. Source topic/partition/offset prevents replay from appending the same source record twice.
- Exact distinct-user counts using a per-window set, following Algorithm 2.
- Persistent checkpoints and atomic Delta commits. Kafka DLQ output and a replay marker share a transaction; consumers use `read_committed`.
- Native Spark SQL for the SQL workspace, including Delta `VERSION AS OF`. Read-only query validation, execution cancellation and result limits are enforced.
- A dashboard with event-time area charts, event-mix donut, value comparisons, hourly heatmap, quarantine reasons, batch outcomes, finalized windows, exact-user trends, measured commit-latency curves and a notification inbox.
- Measured p50/p95/p99 from Kafka timestamp to completed silver commit, live Kafka offset lag, batch rates/durations, state-store metrics and optional webhook routing.

Lightweight chart snapshots are computed by the API over Delta data and cached for ten seconds; user SQL executes on Spark. This avoids starting an additional Spark driver for dashboard polling.

## Project structure

```text
app/          Streaming, SQL, monitoring, event contracts and dashboard
data/         Compressed synthetic visual events and their manifest
docs/         Paper alignment and evaluation instructions
reports/      Current generated test and measurement evidence
research/     Paper-model evaluation and physical baseline comparison
scripts/      Start, seed, verify and measured benchmark commands
sql/          Example analytics queries
tests/        Contract, Spark, SQL, monitoring and model tests
compose.yaml  Replicated Kafka and standalone Spark deployment
```

Runtime lake data, checkpoints, transaction markers and metrics stay in named Docker volumes. Temporary caches and obsolete first-version reports are excluded from the project delivery.

## Event contract

```json
{"event_id":"event-1","user_id":"user-12","event_type":"purchase","event_ts":"2026-11-24T15:30:00+05:30","value":49.5}
```

IDs, event type and timestamp must be nonempty strings. Allowed types are `page_view`, `click`, `purchase` and `sensor`. Timestamps require a timezone; values must be finite nonnegative JSON numbers. Raw payloads and extra fields remain in bronze. The visual dataset also includes regions and devices for inspection.

## Test data and visuals

The packaged compressed dataset contains 100,000 records across six hours. It includes varying activity, event categories and values, along with intentional invalid, duplicate and late records. The adjacent manifest records the exact expectations. The seed script regenerates current timestamps and routes everything through Kafka; it never writes chart values directly.

```sh
docker compose exec -T api python scripts/seed.py --count 100000 --run visual-new
docker compose --profile demo up -d producer
```

The second command starts an optional continuous live producer. Stop it before correctness verification:

```sh
docker compose --profile demo stop producer
```

Gold windows finalize only after the watermark passes their end. With a ten-minute watermark, a one-minute window does not finalize in one minute. Silver-based activity is visible sooner. Idle input can leave the newest windows open.

## Verification and evaluation

```powershell
.\scripts\verify.ps1
```

The script runs real Spark/Delta tests while the main Spark application is stopped, then restarts it and performs Kafka-to-Delta acceptance and checkpoint replay checks. It preserves source data. The acceptance fixture controls event time and should run without another producer.

```sh
# Recreate the paper's controlled model experiments (explicitly simulated).
docker compose run --rm --no-deps tests python -m research.evaluate

# Finite real streaming workload and reconciliation.
docker compose exec -T api python scripts/benchmark.py --count 10000 --rate 100

# Physical naive-baseline and plain-sink comparison on captured bronze.
# Stop the main application first to avoid competing Spark drivers.
docker compose stop pipeline
docker compose run --rm --no-deps -e SPARK_MASTER=local[2] -e SPARK_LOCAL_IP=127.0.0.1 tests python -m research.compare
docker compose up -d pipeline
```

The model campaign includes three one-million-event quality runs, five performance seeds, 300 crash-phase injections and executor/trigger/validation-cost/skew/watermark/cost sweeps. Generated simulation numbers are not hardware measurements and are never used as dashboard telemetry. See `docs/evaluation.md` and `reports/` for executed checks and their limits.

## Scale the Spark executors

Each worker offers two cores and one executor slot. Set the total core budget to twice the worker count, then scale workers:

```powershell
$env:TOTAL_EXECUTOR_CORES = '8'
docker compose up -d --scale spark-worker=4
```

The paper's 1, 2, 4, 8 and 16 executor cases are supported by changing the worker count and total cores. Each worker needs at least 512 MB executor heap plus JVM/Python overhead; large sweeps need substantially more RAM than a small laptop VM. Changing a running application's core budget requires restarting the pipeline, retaining its checkpoints.

## Operations

```sh
docker compose ps
docker compose logs --tail 100 pipeline
docker compose restart pipeline
docker compose stop
docker compose up -d
```

`docker compose down` preserves named volumes. Do not remove volumes or rewind/delete checkpoints during ordinary recovery. Query schemas, window logic and stateful operator changes require a planned new checkpoint/data namespace. Version two uses `/data/paper/` and separate replicated Kafka volumes; first-version data is preserved separately.

Alerts go to a local persisted notification inbox. To route to an external on-call service, configure `ALERT_WEBHOOK_URL` in the API and pipeline environment; no external destination is enabled by default. The `/metrics` endpoint exposes Prometheus-compatible measurements. Kafka lag compares live broker end offsets with the last committed Bronze offsets, falling back to the latest query-progress snapshot when broker metadata is unavailable. It measures source ingestion lag; Silver and Gold progress are reported separately.

This deployment binds host interfaces to localhost. Production deployment additionally needs authentication, TLS, managed storage and a suitable multi-host resource allocation. Containerized distributed execution on one computer does not prove multi-host resilience or production throughput.

## Source-paper alignment

See `docs/paper-alignment.md` for the implementation mapping and exactly-once boundaries. ML anomaly detection, schema-registry governance and multi-region deployment remain future directions, matching the unchanged paper.

## Live dashboard acceptance check

After the stack is ready, run `docker compose exec -T dashboard python scripts/dashboard_check.py` to verify populated metrics, charts and the native SQL action against the live services. Evidence is written to `/data/paper/reports/dashboard.json`.

## Verification evidence

See [VERIFICATION.md](VERIFICATION.md) for completed checks, the visual-data reconciliation and measurement limits. Current machine-readable evidence is in `reports/`; simulation outputs are labeled separately from real cluster results.

## Kafka topic startup

The initializer waits for three registered brokers, creates only missing topics, retries transient Kafka admin failures and requires leaders with at least two in-sync replicas. Existing topics are checked without issuing create requests. An incompatible partition or replication count is reported without changing the topic. Inspect failures with `docker compose logs init-topics`.

Broker port health alone does not establish a writable quorum. Keep sufficient Docker memory available; unrelated Kubernetes containers can starve the local stack. The initializer is mounted from `scripts/init_topics.py`, so this startup fix does not require rebuilding the application image.

## Client workspace

The dashboard now has eight separate pages with direct URLs:

| Page | Route | Features |
| --- | --- | --- |
| Overview | `/` | Selected-period KPIs, purchase-only value, activity, event composition, hourly heatmap and comparison with a preceding period |
| Audience | `/audience` | Region and device breakdowns, engagement bands, distinct users and a top-user export |
| Event Explorer | `/events` | Date/type/region/device filters, literal ID search, sorting, pagination, record inspection and page exports |
| Finalized Metrics | `/finalized` | Gold window ledger, exact per-window user counts, finalized activity and exports |
| Data Quality | `/quality` | Ingestion-based quality metrics, rejection trends, recent batch outcomes and searchable quarantine records |
| Operations | `/operations` | Query stages, heartbeat, lag, latency, batch duration and notification inbox |
| SQL Studio | `/sql` | Native Spark SQL templates, actual table schema, result export and session query history |
| Client Reports | `/reports` | Filtered client brief with analyst commentary, printable HTML and CSV/JSON summaries |

All timestamps and chart axes use UTC. Region and device come from Bronze payloads joined to Silver by source coordinates; absent fields appear as Unknown. Purchase value sums purchase records only in source units. Distinct users across segments or finalized windows must not be summed. Gold does not retain region/device dimensions, so those filters are unavailable on its page. Quality uses ingestion history because invalid records may lack a valid event timestamp.

Charts fill empty recorded-time buckets with zero and adapt their bucket size for long histories. Snapshot reads project needed columns instead of eagerly loading all four tables. Client analytics are cached for up to 25 seconds. Report exports contain synthetic demo records unless you supply your own events. User commentary and SQL history are session-scoped; the local application does not implement tenant isolation or external report delivery.

Run `docker compose exec -T dashboard python scripts/dashboard_check.py` for the live view checks, including a filtered KPI check and native Spark SQL. They write `client-dashboard.json` in the runtime reports directory. Browser checks cover native navigation, report download and mobile rendering separately.
