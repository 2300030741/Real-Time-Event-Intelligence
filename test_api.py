import os
import pytest

pytest.importorskip("duckdb")
from fastapi.testclient import TestClient
from app.api import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    import pyarrow as pa
    from deltalake import write_deltalake
    import app.api as api
    from app.config import Settings
    api.SUMMARY_CACHE.clear()
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    write_deltalake(str(tmp_path / "silver"), pa.table({"event_id": ["a", "b"], "value": [1.0, 2.0],
        "event_type": ["purchase", "click"], "user_id": ["u", "v"], "event_ts": [now, now], "kafka_ts": [now, now]}))
    write_deltalake(str(tmp_path / "bronze"), pa.table({"raw": ["a", "b"]}))
    write_deltalake(str(tmp_path / "quarantine"), pa.table({"raw": pa.array([], pa.string()), "reason": pa.array([], pa.string())}))
    write_deltalake(str(tmp_path / "gold"), pa.table({
        "window_start": pa.array([], pa.timestamp("us", tz="UTC")),
        "window_end": pa.array([], pa.timestamp("us", tz="UTC")),
        "event_type": pa.array([], pa.string()), "events": pa.array([], pa.int64()),
        "users": pa.array([], pa.int64()), "total_value": pa.array([], pa.float64())}))
    monkeypatch.setattr(api, "Settings", lambda: Settings(lake=str(tmp_path), metrics=str(tmp_path / "metrics")))
    class Response:
        ok=True
        def json(self):return {'engine':'Apache Spark SQL','columns':['n'],'rows':[[2]]}
    def native_request(url,**kwargs):
        assert url.endswith('/sql')
        assert kwargs['headers']['X-Internal-Key']
        return Response()
    monkeypatch.setattr(api.requests,'post',native_request)
    return TestClient(app)


def test_sql_forwards_to_native_spark_service(client):
    response = client.post("/sql", json={"sql": "SELECT COUNT(*) n FROM silver"})
    assert response.status_code == 200
    assert response.json()["rows"] == [[2]]
    assert response.json()['engine']=='Apache Spark SQL'


@pytest.mark.parametrize("sql", ["DROP TABLE silver", "SELECT 1; SELECT 2", "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM duckdb_settings()", "COPY silver TO '/tmp/leak.csv'", "SELECT * FROM missing"])
def test_sql_restricts_operations(client, sql):
    assert client.post("/sql", json={"sql": sql}).status_code == 400


def test_api_health_is_separate_from_pipeline_health(client):
    assert client.get("/health").status_code == 200
    assert client.get("/status").json()["healthy"] is False


def test_dashboard_summary_queries_real_tables(client):
    response = client.get("/summary")
    assert response.status_code == 200
    summary = response.json()
    assert summary["ready"] is True
    assert summary["raw"] == 2
    assert summary["clean"] == 2
    assert summary["rejected"] == 0
    assert sum(row["events"] for row in summary["timeline"]) == 2
