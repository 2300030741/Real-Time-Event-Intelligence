import json,time
from pathlib import Path
from app.config import Settings
from app.monitoring import measurements,evaluate_alerts,route_alerts


def test_real_progress_offsets_and_state(tmp_path):
    status={'heartbeat':time.time(),'queries':[{'name':'bronze','progress':{
        'sources':[{'description':'KafkaV2[events.raw]','endOffset':{'events.raw':{'0':10}},'latestOffset':{'events.raw':{'0':14}}}],
        'stateOperators':[{'memoryUsedBytes':1024,'numRowsDroppedByWatermark':3}]}}]}
    (tmp_path/'pipeline.json').write_text(json.dumps(status))
    result=measurements(Settings(metrics=str(tmp_path)))
    assert result['kafka_offset_lag']==4
    assert result['state_store_bytes']==1024
    assert result['late_dropped_last_gold_batch']==3


def test_alert_routing_deduplicates_local_notifications(tmp_path,monkeypatch):
    monkeypatch.delenv('ALERT_WEBHOOK_URL',raising=False)
    cfg=Settings(metrics=str(tmp_path))
    metrics={'batches':[],'kafka_offset_lag':0,'heartbeat_age_seconds':100}
    alerts=evaluate_alerts(metrics,quality_rate=.1)
    assert {a['key'] for a in alerts}=={'pipeline','data-quality'}
    route_alerts(alerts,cfg);route_alerts(alerts,cfg)
    lines=(tmp_path/'alerts/notifications.jsonl').read_text().splitlines()
    assert len(lines)==2


def test_live_lag_uses_broker_end_not_stale_progress(tmp_path,monkeypatch):
    import app.monitoring as module
    (tmp_path/'pipeline.json').write_text(json.dumps({'heartbeat':time.time(),'queries':[
        {'name':'bronze','progress':{'sources':[{'description':'KafkaV2[events.raw]',
        'endOffset':{'events.raw':{'0':10}},'latestOffset':{'events.raw':{'0':10}}}]}}]}))
    monkeypatch.setattr(module,'_latest_offsets',lambda cfg:{'events.raw':{'0':25}})
    result=measurements(Settings(metrics=str(tmp_path),kafka_monitor=True))
    assert result['kafka_offset_lag']==15 and result['lag_is_live']


def test_checkpoint_lag_uses_last_committed_batch(tmp_path):
    from app.monitoring import _committed_offsets
    root=tmp_path/'bronze';(root/'commits').mkdir(parents=True);(root/'offsets').mkdir()
    (root/'commits/2').write_text('v1\n{}')
    (root/'offsets/2').write_text('v1\n{}\n{"events.raw":{"0":20}}')
    (root/'offsets/3').write_text('v1\n{}\n{"events.raw":{"0":30}}')
    assert _committed_offsets(Settings(checkpoints=str(tmp_path)))=={'events.raw':{'0':20}}
