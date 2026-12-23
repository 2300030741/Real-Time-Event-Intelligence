"""Deterministic, visibly varied synthetic workloads; no fabricated metrics."""
import gzip
import json
import math
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from .contract import validate


def visual_records(count=100000, seed=13, run="visual-demo", end=None):
    rng = random.Random(seed)
    end = end or datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(hours=6)
    indices = list(range(count))
    rng.shuffle(indices)
    bad_n, duplicate_n, late_n = int(count*.02), int(count*.015), int(count*.01)
    bad = set(indices[:bad_n])
    duplicate = set(indices[bad_n:bad_n+duplicate_n])
    late = set(indices[bad_n+duplicate_n:bad_n+duplicate_n+late_n])
    previous = None
    for i in range(count):
        u = i / max(1, count-1)
        position = u + .035 * math.sin(6*math.pi*u)
        ts = start + timedelta(hours=6*position)
        kind = rng.choices(["page_view","click","purchase","sensor"],
            [35+15*math.cos(u*6), 30, 10+20*u, 25-10*u])[0]
        value = {"page_view":0, "click":rng.uniform(.1,5), "purchase":rng.lognormvariate(3.8,.65),
            "sensor":22+7*math.sin(u*math.pi*4)+rng.gauss(0,1.2)}[kind]
        event = {"event_id":f"{run}-{i:07d}", "user_id":f"user-{rng.randrange(20000):05d}",
            "event_type":kind, "event_ts":ts.isoformat(), "value":round(value,2),
            "region":rng.choices(["South","North","West","East"],[40,25,20,15])[0],
            "device":rng.choices(["mobile","desktop","sensor"],[55,30,15])[0]}
        if i in bad:
            case = i % 6
            if case == 0:
                yield '{"dataset":"' + run + '","broken":'
                continue
            if case == 1: event["event_id"] = None
            if case == 2: event["event_ts"] = "invalid-time"
            if case == 3: event["value"] = -10
            if case == 4: event["event_type"] = "unknown"
            if case == 5: event["user_id"] = ""
        elif i in duplicate and previous is not None:
            event = dict(previous)
        elif i in late:
            event["event_ts"] = (ts-timedelta(minutes=20)).isoformat()
        raw = json.dumps(event,separators=(",",":"))
        if validate(raw)[1] is None:
            previous = event
        yield raw


def save_visuals(directory, count=100000, seed=13, run="visual-demo"):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "visual-events.jsonl.gz"
    ids, types, reasons = set(), Counter(), Counter()
    valid_count = 0
    earliest = latest = None
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as handle:
        for raw in visual_records(count, seed, run):
            handle.write(raw+"\n")
            event, reason = validate(raw)
            if reason:
                reasons[reason]+=1
            else:
                valid_count+=1
                ids.add(event["event_id"])
                types[event["event_type"]]+=1
                stamp=event["event_ts"]
                earliest=min(earliest or stamp,stamp)
                latest=max(latest or stamp,stamp)
    manifest={"run":run,"seed":seed,"records":count,"valid_records":valid_count,
        "unique_valid_ids":len(ids),"duplicate_records":valid_count-len(ids),
        "invalid_records":sum(reasons.values()),"types":dict(types),"quarantine_reasons":dict(reasons),
        "event_time_start":earliest,"event_time_end":latest,"file":path.name}
    (directory/"visual-manifest.json").write_text(json.dumps(manifest,indent=2))
    return manifest
