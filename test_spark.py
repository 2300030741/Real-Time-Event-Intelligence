"""Real Spark + Delta tests. Run in the project image, not a simulator."""
import json
import os
from datetime import datetime
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_SPARK_TESTS") != "1", reason="Requires project Docker image")


@pytest.fixture(scope="module")
def spark():
    from app.spark import session
    s = session("integration-tests")
    yield s
    s.stop()


def test_partial_commit_replay_bounded_dedup_and_late_preservation(spark, tmp_path, monkeypatch):
    from app.config import Settings
    from app.pipeline import initialize, process_batch, BRONZE_SCHEMA
    cfg = Settings(lake=str(tmp_path / "lake"),metrics=str(tmp_path/'metrics'))
    initialize(spark, cfg)
    def event(eid, ts="2026-01-01T00:00:00Z", value=10):
        return json.dumps(dict(event_id=eid, user_id="u", event_type="purchase", event_ts=ts, value=value))
    def batch(raws, start=0):
        return spark.createDataFrame([(r, "events.raw", 0, start+i, datetime(2026, 1, 1)) for i, r in enumerate(raws)], BRONZE_SCHEMA)
    # Two payloads share an ID but have different timestamps and values.
    first = batch([event("a"), event("a", "2026-01-01T00:01:00Z", 99), '{', event("b")])
    monkeypatch.setenv("FAIL_ONCE_AFTER_QUARANTINE", str(tmp_path / "crashed"))
    with pytest.raises(Exception, match="Injected failure"):
        process_batch(first, 0, cfg)
    assert spark.read.format("delta").load(cfg.lake + "/quarantine").count() == 1
    process_batch(first, 0, cfg)
    process_batch(first, 0, cfg)
    assert spark.read.format("delta").load(cfg.lake + "/quarantine").count() == 1
    assert spark.read.format("delta").load(cfg.lake + "/silver").count() == 2
    # A later batch repeats the same ID and introduces a very old event.
    process_batch(batch([event("a", value=88), event("late", "2020-01-01T00:00:00Z")], 4), 1, cfg)
    silver = spark.read.format("delta").load(cfg.lake + "/silver")
    assert silver.count() == 3
    assert silver.filter("event_id = 'a'").first().value == 10
    assert silver.filter("event_id = 'late'").count() == 1
    process_batch(batch([event('advance','2026-01-01T00:30:00Z')],6),2,cfg)
    expired=batch([event('a','2026-01-01T00:31:00Z',77)],7)
    process_batch(expired,3,cfg)
    process_batch(expired,3,cfg)
    silver=spark.read.format('delta').load(cfg.lake+'/silver')
    assert silver.count()==5
    assert silver.filter("event_id='a'").count()==2


def test_real_watermark_finalization_and_late_exclusion(spark, tmp_path):
    from app.config import Settings
    from app.pipeline import initialize, SILVER_SCHEMA
    from pyspark.sql import functions as F
    cfg = Settings(lake=str(tmp_path / "lake"))
    initialize(spark, cfg)
    path = cfg.lake + "/silver"
    output = str(tmp_path / "final")
    stream = (spark.readStream.format("delta").load(path)
        .withWatermark("event_ts", "5 seconds")
        .groupBy(F.window("event_ts", "5 seconds"), "event_type")
        .agg(F.count('*').alias('count'),F.size(F.collect_set('user_id')).alias('users')))
    q = (stream.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation", str(tmp_path / "checkpoint")).start(output))
    def append(eid, seconds, user='u'):
        ts = datetime(2026, 1, 1, 0, 0, seconds)
        spark.createDataFrame([(eid, user, "click", ts, 1.0, "events.raw", 0, seconds, ts)], SILVER_SCHEMA).write.format("delta").mode("append").save(path)
        q.processAllAvailable()
    try:
        append("early", 0)
        append('early-two',2,'v')
        append("advance", 20)
        append("advance-again", 30)
        finalized=spark.read.format("delta").load(output).filter("window.start = TIMESTAMP '2026-01-01 00:00:00'").first()
        assert finalized['count']==2 and finalized['users']==2
        append("too-late", 1)
        result = spark.read.format("delta").load(output)
        assert result.filter("window.start = TIMESTAMP '2026-01-01 00:00:00'").first()["count"] == 2
        assert spark.read.format("delta").load(path).filter("event_id = 'too-late'").count() == 1
    finally:
        q.stop()


def test_native_spark_sql_and_delta_time_travel(spark,tmp_path):
    import requests
    from app.config import Settings
    from app.pipeline import initialize,SILVER_SCHEMA
    from app.sql_service import serve
    cfg=Settings(lake=str(tmp_path/'lake'))
    initialize(spark,cfg)
    ts=datetime(2026,1,1)
    spark.createDataFrame([('x','u','click',ts,1.,'events.raw',0,0,ts),
        ('y','v','click',ts,2.,'events.raw',0,1,ts)],SILVER_SCHEMA).write.format('delta').mode('append').save(cfg.lake+'/silver')
    server=serve(spark,cfg,port=0)
    url=f'http://127.0.0.1:{server.server_address[1]}/sql'
    try:
        response=requests.post(url,json={'sql':'SELECT COUNT(DISTINCT user_id) FROM silver'},headers={'X-Internal-Key':cfg.internal_key},timeout=60)
        assert response.status_code==200,response.text
        assert response.json()['engine']=='Apache Spark SQL'
        assert response.json()['rows']==[[2]]
        old=requests.post(url,json={'sql':'SELECT COUNT(*) FROM silver VERSION AS OF 0'},headers={'X-Internal-Key':cfg.internal_key},timeout=60)
        assert old.status_code==200,old.text
        assert old.json()['rows']==[[0]]
        freshness=requests.post(url,json={'sql':'SELECT current_timestamp() - MAX(event_ts) AS age FROM silver'},headers={'X-Internal-Key':cfg.internal_key},timeout=60)
        assert freshness.status_code==200,freshness.text
        assert isinstance(freshness.json()['rows'][0][0],str)
    finally:server.shutdown()
