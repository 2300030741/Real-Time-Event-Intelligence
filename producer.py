import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from .config import Settings, TYPES
from .contract import validate


def generate(count, seed=13, malformed=0.02, duplicates=0.015, late=0.01, base_time=None, run_id=None):
    """Seeded fixtures; run ID isolates repeated live runs. Rates are disjoint."""
    if min(malformed, duplicates, late) < 0 or malformed + duplicates + late > 1:
        raise ValueError("Fault rates must be nonnegative and sum to at most one")
    rng = random.Random(seed)
    base = base_time or datetime.now(timezone.utc)
    namespace = uuid.uuid5(uuid.NAMESPACE_URL, run_id or f"fixture-{seed}")
    previous = None
    for i in range(count):
        event = {"event_id": str(uuid.uuid5(namespace, str(i))),
            "user_id": f"user-{rng.randrange(100)}", "event_type": rng.choice(TYPES),
            "event_ts": (base + timedelta(milliseconds=i)).isoformat(),
            "value": round(rng.uniform(0, 250), 2)}
        fault = rng.random()
        if fault < malformed:
            kind = rng.randrange(5)
            if kind == 0:
                yield '{"broken":'
                continue
            if kind == 1: event["event_id"] = None
            if kind == 2: event["event_ts"] = "not-a-timestamp"
            if kind == 3: event["value"] = -1
            if kind == 4: event["event_type"] = "unknown"
        elif fault < malformed + duplicates and previous:
            event = dict(previous)
        elif fault < malformed + duplicates + late:
            event["event_ts"] = (base - timedelta(minutes=20)).isoformat()
        raw = json.dumps(event)
        if validate(raw)[1] is None:
            previous = event
        yield raw


def send(records, bootstrap=None, rate=0):
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": bootstrap or Settings().kafka,
        "enable.idempotence": True, "acks": "all", "delivery.timeout.ms": 300000,
        "request.timeout.ms":60000,"linger.ms":20,"batch.size":262144,
        "compression.type":"lz4","queue.buffering.max.kbytes":262144})
    errors = []
    def delivered(err, _):
        if err:
            errors.append(str(err))
    count = 0
    started = time.monotonic()
    for raw in records:
        event, _ = validate(raw)
        key = event["user_id"] if event else "invalid"
        while True:
            try:
                producer.produce("events.raw", key=key, value=raw, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.2)
        producer.poll(0)
        count += 1
        if rate:
            time.sleep(max(0, started + count / rate - time.monotonic()))
    pending = producer.flush(310)
    if errors or pending:
        raise RuntimeError(f"Kafka delivery failed: pending={pending}, errors={errors[:5]}")
    return count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=0, help="0 means continuous")
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--seed", type=int, default=13)
    parser.add_argument("--manifest", help="Save finite-run source records for reconciliation")
    args = parser.parse_args()
    if args.count < 0 or args.rate < 0:
        parser.error("Count and rate must be nonnegative")
    if args.manifest and not args.count:
        parser.error("A manifest requires a finite --count")
    run_id = str(uuid.uuid4())
    if args.count:
        rows = list(generate(args.count, args.seed, run_id=run_id))
        if args.manifest:
            path = Path(args.manifest)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("\n".join(rows) + "\n", encoding="utf-8")
        print(json.dumps({"sent": send(rows, rate=args.rate), "run_id": run_id}))
    else:
        while True:
            send(generate(100, args.seed, run_id=str(uuid.uuid4())), rate=args.rate)


if __name__ == "__main__":
    main()
