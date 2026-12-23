# Verification - 25 November 2026

## Automated checks

60 distinct tests passed across unit-tests.xml, spark-recovery-tests.xml and native-sql-tests.xml (latest result per test; see reports/test-summary.json). The initial Spark run found a freshness-query validation defect. It was corrected and its native SQL/time-travel test passed on rerun. The two passing recovery cases were retained from the initial run.

Coverage includes validation, malformed payloads, deterministic dataset generation, partial-commit replay, bounded event-ID retention and expiry, valid late-event retention, watermarked finalization, exact distinct users, transactional DLQ reconciliation, operational alerts, source lag, restricted native Spark SQL and Delta version queries.

## Visual dataset and interface

All 100,000 expected visual-demo payload occurrences are present in Kafka, with zero missing. All 96,500 expected unique valid IDs are in Silver. The manifest and compressed payloads are in data/. See reports/visual-reconciliation.json and reports/visual-source-recovery.json.

The lake includes an earlier partial seed and repair records, so whole-lake totals exceed this dataset's size. The live Streamlit check passed with seven populated metrics, nine charts and a successful native Spark SQL action (reports/dashboard.json). Default history includes all recorded data.

## End-to-end recovery

The actual Kafka / Spark / Delta / Kafka DLQ acceptance scenario passed: eight unique records from a duplicate-containing batch, two quarantined records reaching DLQ, event-time advancement finalizing Gold, and a late event retained in Silver without revising finalized Gold.

Driver restart followed by nine replayed records preserved ten Silver rows and two quarantined rows (reports/e2e.json).

A complete read-committed DLQ audit found 4,002 committed records and 4,002 distinct source keys for 4,002 quarantined inputs after an injected failure following Kafka transaction commit (reports/dlq-reconciliation.json).

## Broker and worker interruptions

Both physical interruption checks passed. While one Kafka broker was stopped, 100 submitted records reconciled in Silver (103.63 seconds observed). After stopping and restoring the Spark worker, 100 queued records reconciled (102.90 seconds observed). These times include polling and workload completion, not pure restart duration. All three replicas were back in sync after the checks. See reports/failure-broker.json and reports/failure-executor.json.

## Actual cluster

Three Kafka brokers; source and DLQ each have 32 partitions, three replicas and three in-sync replicas at acceptance. Spark standalone master, one two-core worker and a running distributed streaming application (reports/cluster.json). Monitoring verified live Kafka lag zero with a fresh driver heartbeat.

## Finite physical workload

A 1,000-record run at an offered 100 records/second reconciled all 975 expected unique valid IDs. It contained 12 invalid records. Observed completion took 153.76 seconds including producer pacing, warm-up, source processing and polling, or 6.34 completed unique IDs/second. This is a finite completion measurement, not sustainable maximum throughput (reports/physical-benchmark.json).

## Scope and limits

reports/research-simulation.json is simulated evidence, not physical throughput evidence or a claim to reproduce the paper's exact numerical tables. The 2/4/8/16-executor physical capacity campaign, physical baseline-comparison campaign and multi-host resilience are not validated on this 3.663 GiB Docker allocation. Runnable benchmark, failure and baseline-comparison tools are provided. Queueing latency includes interruptions and cold startup; it is not a steady-state result.

The Word paper SHA-256 is unchanged. The abstract is no longer available at its original external path; this project did not modify it (reports/source-documents.json).

Only project containers remain running. Unrelated MinIO was stopped; the separate BuildKit worker was already stopped. Images and volumes are preserved (reports/docker-workloads.json).

## Kafka initialization regression

The topic initializer was changed to avoid issuing create RPCs for already initialized topics and to retry transient admin failures, partial metadata and insufficient ISR. Four targeted regression tests passed. The live initializer completed with exit code zero on the existing 32/32/1 partition topics without replacing data, and all four streaming queries plus native Spark SQL were ready. The deployed Research checkout was updated as well.

## Client UI enhancement — 26 November 2026

Added eight client workspace pages: Overview, Audience, Event Explorer, Finalized Metrics, Data Quality, Operations, SQL Studio and Client Reports. Date/type/region/device filters, server-side event pagination, CSV/JSON downloads and a printable HTML client brief expose recorded data without changing the streaming model or source paper. Gold metrics explicitly retain their supported date/type scope and distinct-user semantics. Sample data is labelled synthetic.

Validation: 18 API and client analytics tests passed, including parameterized filtering, pagination, schema inspection, quarantine, purchase-only values and safe exports. All eight page render checks passed, including a native Spark SQL query. Chrome verified all eight routes, rendered charts, a populated client brief download and a mobile layout. Evidence: reports/client-analytics-tests.xml, reports/client-dashboard.json and reports/client-browser.json. These checks supplement the earlier pipeline evidence above; they are not a new physical capacity benchmark.
