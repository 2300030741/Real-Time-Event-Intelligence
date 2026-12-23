"""Kafka -> bronze -> silver/quarantine -> gold + replayable DLQ relay."""
import json
import os
import signal
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T, Window
from .config import Settings, duration_seconds
from .contract import validate
from .spark import session
from .sql_service import serve
from .dlq import TransactionalDLQ
from .monitoring import measurements,evaluate_alerts,route_alerts
from .kafka_admin import wait_for_topics

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("value", T.DoubleType()),
    T.StructField("reason", T.StringType()),
])
BRONZE_SCHEMA = "raw STRING, topic STRING, partition INT, offset LONG, kafka_ts TIMESTAMP"
SILVER_SCHEMA = "event_id STRING, user_id STRING, event_type STRING, event_ts TIMESTAMP, value DOUBLE, topic STRING, partition INT, offset LONG, kafka_ts TIMESTAMP"
QUARANTINE_SCHEMA = BRONZE_SCHEMA + ", reason STRING"
GOLD_SCHEMA = "window_start TIMESTAMP, window_end TIMESTAMP, event_type STRING, events LONG, users LONG, total_value DOUBLE"


@F.udf(EVENT_SCHEMA)
def parse_event(raw):
    event, reason = validate(raw)
    if reason:
        return (None, None, None, None, None, reason)
    return (event["event_id"], event["user_id"], event["event_type"],
            event["event_ts"], float(event["value"]), None)


def initialize(spark, cfg):
    for table, schema in (("bronze", BRONZE_SCHEMA), ("silver", SILVER_SCHEMA),
                          ("quarantine", QUARANTINE_SCHEMA), ("gold", GOLD_SCHEMA)):
        path = f"{cfg.lake}/{table}"
        if not DeltaTable.isDeltaTable(spark, path):
            (DeltaTable.createIfNotExists(spark).location(path)
             .addColumns(spark.createDataFrame([],schema).schema).execute())


def process_batch(batch, batch_id, cfg):
    """Each sink is idempotent; no cross-table atomicity is claimed.

    Active IDs are bounded by max previously seen event time minus the
    watermark delay, following Algorithm 1. Valid late events remain in
    silver. Kafka coordinates make recovery idempotent even after ID expiry.
    """
    if batch.isEmpty():
        return
    started = time.monotonic()
    parsed = batch.withColumn("e", parse_event("raw")).cache()
    accepted = None
    try:
        rejected = parsed.filter("e.reason IS NOT NULL").select(
            "raw", "topic", "partition", "offset", "kafka_ts", F.col("e.reason").alias("reason"))
        (rejected.write.format("delta").mode("append")
         .option("txnAppId", "quarantine-v2").option("txnVersion", batch_id)
         .save(f"{cfg.lake}/quarantine"))
        # Used only by the recovery test; crashes after one table commits.
        crash_marker = os.getenv("FAIL_ONCE_AFTER_QUARANTINE")
        if crash_marker and not Path(crash_marker).exists():
            Path(crash_marker).parent.mkdir(parents=True, exist_ok=True)
            Path(crash_marker).touch()
            raise RuntimeError("Injected failure after quarantine commit")
        valid = parsed.filter("e.reason IS NULL").select(
            "e.event_id", "e.user_id", "e.event_type",
            F.to_timestamp("e.event_ts").alias("event_ts"), "e.value",
            "topic", "partition", "offset", "kafka_ts")
        order = Window.partitionBy("event_id").orderBy("topic", "partition", "offset")
        valid_count = valid.count()
        valid = valid.withColumn("_rank", F.row_number().over(order)).filter("_rank = 1").drop("_rank")
        previous = batch.sparkSession.read.format("delta").load(f"{cfg.lake}/silver")
        maximum = previous.agg(F.max("event_ts")).first()[0]
        if maximum is not None:
            cutoff = maximum - timedelta(seconds=duration_seconds(cfg.watermark))
            active_ids = previous.filter(F.col("event_ts") >= F.lit(cutoff)).select("event_id").distinct()
            valid = valid.join(active_ids, "event_id", "left_anti")
        accepted = valid.cache()
        accepted_count = accepted.count()
        (DeltaTable.forPath(batch.sparkSession, f"{cfg.lake}/silver").alias("target")
         .merge(accepted.alias("source"), "target.topic = source.topic AND target.partition = source.partition AND target.offset = source.offset")
         .whenNotMatchedInsertAll().execute())
        committed = datetime.now(timezone.utc)
        latencies = (accepted.select((F.lit(committed).cast("double") - F.col("kafka_ts").cast("double")).alias("seconds"))
            .agg(F.expr("percentile_approx(seconds, array(0.5, 0.95, 0.99), 10000)").alias("p"))).first()[0]
        metrics = {"batch_id": batch_id, "committed_at": committed.isoformat(),
            "raw_records": parsed.count(), "valid_records": valid_count,
            "quarantined": rejected.count(), "accepted": accepted_count,
            "duplicates_suppressed": valid_count - accepted_count,
            "duration_seconds": time.monotonic() - started,
            "commit_latency_seconds": dict(zip(("p50", "p95", "p99"), latencies or (None, None, None))),
            "watermark_cutoff": cutoff.isoformat() if maximum else None}
        folder = Path(cfg.metrics) / "batches"
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / f"{batch_id:020d}.json"
        temporary = target.with_suffix(".tmp")
        if not target.exists():
            temporary.write_text(json.dumps(metrics))
            temporary.replace(target)
    finally:
        if accepted is not None:
            accepted.unpersist()
        parsed.unpersist()


def write_status(cfg, queries, state="running"):
    Path(cfg.metrics).mkdir(parents=True, exist_ok=True)
    payload = {"state": state, "heartbeat": time.time(), "queries": []}
    for q in queries:
        active=q.isActive
        payload["queries"].append({"name": q.name, "active": active,
            "status": q.status, "progress": q.lastProgress,
            "error": str(q.exception()) if not active and q.exception() else None})
    collected=time.time()
    payload['snapshot_duration_seconds']=collected-payload['heartbeat']
    payload['heartbeat']=collected
    target = Path(cfg.metrics) / "pipeline.json"
    temp = target.with_suffix(".tmp")
    temp.write_text(json.dumps(payload, default=str), encoding="utf-8")
    temp.replace(target)
    if state=='running':
        measured=measurements(cfg)
        batches=measured['batches']
        raw_count=sum(b['raw_records'] for b in batches)
        bad_count=sum(b['quarantined'] for b in batches)
        route_alerts(evaluate_alerts(measured,bad_count/max(1,raw_count)),cfg)


def run():
    cfg = Settings()
    wait_for_topics(cfg.kafka)
    spark = session(settings=cfg)
    initialize(spark, cfg)
    sql_server = serve(spark, cfg)
    queries = []
    stopping = False
    def stop(*_):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        source = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka).option("subscribe", "events.raw")
            .option("startingOffsets", "earliest").option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", str(cfg.max_offsets)).load()
            .select(F.col("value").cast("string").alias("raw"), "topic", "partition", "offset",
                    F.col("timestamp").alias("kafka_ts")))
        queries.append(source.writeStream.queryName("bronze").format("delta")
            .option("checkpointLocation", f"{cfg.checkpoints}/bronze")
            .trigger(processingTime=cfg.trigger).start(f"{cfg.lake}/bronze"))
        bronze = spark.readStream.format("delta").load(f"{cfg.lake}/bronze")
        queries.append(bronze.writeStream.queryName("clean")
            .foreachBatch(lambda df, bid: process_batch(df, bid, cfg))
            .option("checkpointLocation", f"{cfg.checkpoints}/clean")
            .trigger(processingTime=cfg.trigger).start())
        silver = spark.readStream.format("delta").load(f"{cfg.lake}/silver")
        gold = (silver.withWatermark("event_ts", cfg.watermark)
            .groupBy(F.window("event_ts", cfg.window), "event_type")
            .agg(F.count("*").alias("events"), F.size(F.collect_set("user_id")).cast("long").alias("users"),
                 F.sum("value").alias("total_value"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"), "event_type", "events", "users", "total_value"))
        queries.append(gold.writeStream.queryName("gold").format("delta").outputMode("append")
            .option("checkpointLocation", f"{cfg.checkpoints}/gold")
            .trigger(processingTime=cfg.trigger).start(f"{cfg.lake}/gold"))
        rejected = spark.readStream.format("delta").load(f"{cfg.lake}/quarantine")
        def start_dlq():
            dlq = TransactionalDLQ(cfg.kafka,eager=False)
            return (rejected.writeStream.queryName("dlq").foreachBatch(dlq.write)
                .option("checkpointLocation", f"{cfg.checkpoints}/dlq")
                .trigger(processingTime=cfg.trigger).start())
        queries.append(start_dlq())
        dlq_restarts=0
        while not stopping:
            write_status(cfg, queries)
            for index,q in enumerate(queries):
                if not q.isActive:
                    if q.name=='dlq' and dlq_restarts<3:
                        dlq_restarts+=1
                        q.stop()
                        queries[index]=start_dlq()
                    else:
                        raise RuntimeError(f"Query {q.name} terminated: {q.exception()}")
            time.sleep(2)
    finally:
        for q in queries:
            q.stop()
        write_status(cfg, queries, "stopped")
        sql_server.shutdown()
        spark.stop()


if __name__ == "__main__":
    run()
