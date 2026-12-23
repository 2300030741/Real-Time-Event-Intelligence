"""Run inside the API container after starting the stack.

Initial stage injects deterministic faults and advances event time. Replay
stage is run AFTER restarting the pipeline with its original checkpoints.
All checks hit the actual Kafka/Spark/Delta/API path.
"""
import argparse
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests
from app.producer import send
from confluent_kafka import Consumer

ROOT = Path("/data/paper/reports")
API = "http://localhost:8000"


def sql(query):
    r = requests.post(API + "/sql", json={"sql": query}, timeout=150)
    r.raise_for_status()
    return r.json()["rows"]


def wait(check, description, timeout=240):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                print("PASS:", description, flush=True)
                return
        except (requests.RequestException, KeyError, IndexError) as exc:
            last = str(exc)
        time.sleep(3)
    raise AssertionError(f"Timeout: {description}; last={last}")


def event(run, suffix, ts, **changes):
    return json.dumps({"event_id": f"{run}-{suffix}", "user_id": "test-user", "event_type": "purchase",
        "event_ts": ts.isoformat(), "value": 10.0, **changes})


def count(run, table="silver"):
    return sql(f"SELECT COUNT(*) FROM {table} WHERE event_id LIKE '{run}-%'")[0][0]


def initial():
    ROOT.mkdir(parents=True, exist_ok=True)
    wait(lambda: requests.get(API + "/status", timeout=15).json().get("healthy"), "four streaming queries ready")
    run = "verify-" + uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc).replace(microsecond=0)
    old = now - timedelta(minutes=15)
    maximum = sql("SELECT MAX(event_ts) FROM silver")[0][0]
    if maximum:
        seen = datetime.fromisoformat(maximum.replace("Z", "+00:00"))
        if seen.tzinfo is None:
            seen = seen.replace(tzinfo=timezone.utc)
        # Stay ahead of a previous verification run's watermark.
        old = max(old, seen - timedelta(minutes=9))
    advance = old.replace(second=0, microsecond=0) + timedelta(minutes=11, seconds=1)
    old_start = old.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    gold_query = f"SELECT COALESCE(SUM(events),0) FROM gold WHERE window_start = TIMESTAMP '{old_start}' AND event_type = 'purchase'"
    old_end=(old.replace(second=0,microsecond=0)+timedelta(minutes=1)).strftime('%Y-%m-%d %H:%M:%S')
    prior_window_count=sql(f"SELECT COUNT(*) FROM silver WHERE event_type='purchase' AND event_ts >= TIMESTAMP '{old_start}' AND event_ts < TIMESTAMP '{old_end}'")[0][0]
    records = [event(run, i, old) for i in range(8)]
    records += [event(run, 0, old + timedelta(seconds=1), value=999)]
    records += [event(run, "invalid", old, value=-1), '{"run":"' + run + '","broken":']
    started = time.monotonic()
    send(records)
    wait(lambda: count(run) == 8, "8 unique valid IDs committed to silver")
    observed = time.monotonic() - started
    wait(lambda: sql(f"SELECT COUNT(*) FROM quarantine WHERE raw LIKE '%{run}%'")[0][0] == 2,
         "both malformed/invalid records quarantined")
    assert sql(f"SELECT value FROM silver WHERE event_id = '{run}-0'")[0][0] == 10
    send([event(run, "advance", advance)])
    wait(lambda: count(run) == 9, "event-time advancement processed")
    # A second commit/no-data trigger propagates the watermark to finalization.
    wait(lambda: sql(gold_query)[0][0] == prior_window_count + 8,
         "old window finalized in gold after watermark advancement")
    before = sql("SELECT COALESCE(SUM(events),0) FROM gold")[0][0]
    send([event(run, "late", old - timedelta(minutes=20))])
    wait(lambda: count(run) == 10, "late event retained in silver")
    time.sleep(12)
    assert sql("SELECT COALESCE(SUM(events),0) FROM gold")[0][0] == before, "late event must not revise finalized gold"
    consumer = Consumer({"bootstrap.servers": "kafka:9092,kafka-2:9092,kafka-3:9092", "group.id": run,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,"isolation.level":"read_committed"})
    consumer.subscribe(["events.dlq"])
    found = set()
    deadline = time.monotonic() + 90
    try:
        while len(found) < 2 and time.monotonic() < deadline:
            message = consumer.poll(2)
            if message and not message.error():
                payload = json.loads(message.value())
                if run in payload["raw"]:
                    found.add(message.key().decode())
    finally:
        consumer.close()
    assert len(found) == 2, "quarantined records must reach Kafka DLQ with stable source keys"
    result = {"run": run, "records": records, "replay_record":event(run,'advance',advance), "initial_checks": "passed",
              "unique_silver": 10, "quarantined": 2, "dlq_unique": 2,
              "time_to_observe_first_8_seconds": round(observed, 3),
              "metric_note": "Includes delivery and API polling; not a throughput benchmark.",
              "tested_at": datetime.now(timezone.utc).isoformat()}
    (ROOT / "e2e.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


def replay():
    result = json.loads((ROOT / "e2e.json").read_text())
    run = result["run"]
    restarted_at=time.time()
    def fresh_heartbeat():
        status=requests.get(API+'/status',timeout=15).json()
        return status.get('healthy') and status.get('heartbeat',0)>=restarted_at
    wait(fresh_heartbeat, "pipeline healthy after restart")
    # Replay valid records only. Rejected messages resent at NEW Kafka offsets
    # are distinct source records and should correctly be quarantined again.
    before = sql(f"SELECT COUNT(*) FROM bronze WHERE raw LIKE '%{run}%'")[0][0]
    sent_at = datetime.now(timezone.utc)
    send([result['replay_record']]*9)
    wait(lambda: sql(f"SELECT COUNT(*) FROM bronze WHERE raw LIKE '%{run}%'")[0][0] == before + 9,
         "replayed records durably captured in bronze")
    # Wait until clean has consumed the new bronze Delta version.
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        status = requests.get(API + "/status", timeout=150).json()
        clean = next((q for q in status.get("queries", []) if q["name"] == "clean"), {})
        progress = clean.get("progress") or {}
        stamp = progress.get("timestamp")
        processed_after_send = stamp and datetime.fromisoformat(stamp.replace("Z", "+00:00")) >= sent_at
        if processed_after_send and not clean.get("status", {}).get("isTriggerActive", True) and not clean.get("status", {}).get("isDataAvailable", True):
            break
        time.sleep(2)
    else:
        raise AssertionError("Clean query did not finish processing replay batches")
    assert count(run) == 10
    assert sql(f"SELECT COUNT(*) FROM quarantine WHERE raw LIKE '%{run}%'")[0][0] == 2
    result["restart_and_replay_checks"] = "passed"
    result["silver_after_replay"] = count(run)
    (ROOT / "e2e.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["initial", "replay"])
    args = parser.parse_args()
    initial() if args.stage == "initial" else replay()
