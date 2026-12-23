"""Read-only SQL and operations API over real Delta snapshots."""
import json
import time
from datetime import datetime, timezone
from pathlib import Path
import duckdb
import pyarrow as pa
import requests
from threading import Lock
from deltalake import DeltaTable
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from .config import Settings
from .sql_service import validate_sql
from .monitoring import measurements, evaluate_alerts, route_alerts

app = FastAPI(title="Event Intelligence", version="1.0.0")
pa.set_cpu_count(2)
pa.set_io_thread_count(2)
TABLES = ("bronze", "silver", "quarantine", "gold")
SUMMARY_CACHE = {}
SUMMARY_LOCK = Lock()


def connection(tables=TABLES):
    conn = duckdb.connect()
    conn.execute("SET memory_limit='512MB'")
    conn.execute("SET threads=2")
    try:
        for name in tables:
            path = Path(Settings().lake) / name
            if (path / "_delta_log").exists():
                # Keep the Delta snapshot, but let Arrow scan only the columns
                # and row groups needed by each client query.
                conn.register(name, DeltaTable(str(path)).to_pyarrow_dataset())
        conn.execute("SET enable_external_access=false")
        return conn
    except Exception:
        conn.close()
        raise


def query(sql, tables=TABLES):
    conn = connection(tables)
    try:
        result = conn.execute(sql)
        columns = [col[0] for col in result.description]
        return [dict(zip(columns, row)) for row in result.fetchall()]
    finally:
        conn.close()


@app.get("/health")
def health():
    return {"status": "ok", "service": "api"}


@app.get("/status")
def status():
    try:
        data = json.loads((Path(Settings().metrics) / "pipeline.json").read_text())
        data["heartbeat_age_seconds"] = time.time() - data["heartbeat"]
        data["healthy"] = (data["state"] == "running" and data["heartbeat_age_seconds"] < 45
            and len(data["queries"]) == 4 and all(q["active"] for q in data["queries"]))
        return data
    except (OSError, ValueError):
        return {"healthy": False, "state": "starting", "queries": []}


@app.get("/summary")
def summary(hours: int = Query(0,ge=0,le=168)):
    with SUMMARY_LOCK:
        cached=SUMMARY_CACHE.get(hours)
        if cached and time.monotonic()-cached[0]<10:
            return cached[1]
        result=build_summary(hours)
        SUMMARY_CACHE.clear()
        SUMMARY_CACHE[hours]=(time.monotonic(),result)
        return result


def build_summary(hours):
    cfg = Settings()
    missing = [t for t in TABLES if not (Path(cfg.lake) / t / "_delta_log").exists()]
    if missing:
        return {"ready": False, "missing": missing}
    counts = query("SELECT (SELECT COUNT(*) FROM bronze) raw, (SELECT COUNT(*) FROM silver) clean, "
        "(SELECT COUNT(*) FROM quarantine) rejected, (SELECT COUNT(*) FROM gold) finalized_windows")
    latest = query("SELECT MAX(event_ts) latest_event, MAX(kafka_ts) latest_ingest FROM silver", ("silver",))[0]
    quality = query("SELECT reason, COUNT(*) events FROM quarantine GROUP BY reason ORDER BY events DESC", ("quarantine",))
    types = query("SELECT event_type, COUNT(*) events, SUM(value) total_value FROM silver GROUP BY event_type", ("silver",))
    cutoff=f"WHERE event_ts >= current_timestamp - INTERVAL '{hours} hours' " if hours else ''
    timeline = query('SELECT date_trunc(\'minute\', event_ts) AS "minute", event_type, COUNT(*) events, SUM(value) total_value FROM silver '
        +cutoff+'GROUP BY 1,2 ORDER BY 1', ("silver",))
    monitor=measurements(cfg)
    quality_rate=counts[0]['rejected']/max(1,counts[0]['raw'])
    alerts=route_alerts(evaluate_alerts(monitor,quality_rate),cfg)
    return {"ready": True, **counts[0], **latest,
        "quality": quality, "types": types, "timeline": timeline,
        "gold": query("SELECT * FROM gold ORDER BY window_end DESC LIMIT 2000", ("gold",)),
        "monitoring":monitor,"alerts":alerts,
        "generated_at": datetime.now(timezone.utc),
        "watermark": cfg.watermark, "window": cfg.window}


@app.get("/events")
def events(limit: int = Query(100, ge=1, le=1000)):
    try:
        return query(f"SELECT * FROM silver ORDER BY kafka_ts DESC LIMIT {limit}", ("silver",))
    except duckdb.CatalogException:
        return []


class SQLRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=12000)


@app.post("/sql")
def sql(body: SQLRequest):
    try:
        validate_sql(body.sql)
        cfg=Settings()
        response=requests.post(cfg.sql_url+'/sql',json={'sql':body.sql},
            headers={'X-Internal-Key':cfg.internal_key},timeout=cfg.sql_timeout+10)
        if not response.ok:
            raise HTTPException(response.status_code,response.json().get('detail',response.text))
        return response.json()
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except requests.RequestException as exc:
        raise HTTPException(503,'Spark SQL is starting or unavailable') from exc


@app.get('/monitoring')
def monitoring():
    return measurements(Settings())


@app.get('/notifications')
def notifications():
    path=Path(Settings().metrics)/'alerts/notifications.jsonl'
    if not path.exists():return []
    return [json.loads(line) for line in path.read_text().splitlines()[-100:] if line.strip()]


@app.get('/metrics')
def prometheus():
    from fastapi.responses import PlainTextResponse
    data=measurements(Settings())
    lines=[f"pipeline_kafka_offset_lag {data['kafka_offset_lag']}",
        f"pipeline_state_store_bytes {data['state_store_bytes']}",
        f"pipeline_heartbeat_age_seconds {data['heartbeat_age_seconds']}"]
    for name,value in data['latest'].get('commit_latency_seconds',{}).items():
        if value is not None:lines.append(f'pipeline_commit_latency_seconds{{quantile="{name}"}} {value}')
    return PlainTextResponse('\n'.join(lines)+'\n')


from .client_analytics import create_router
app.include_router(create_router(connection, lambda: Settings()))
