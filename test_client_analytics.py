import json
from datetime import datetime, timezone
import pyarrow as pa
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient
import app.api as api
from app.config import Settings
from app.client_analytics import CACHE


@pytest.fixture
def client(tmp_path,monkeypatch):
    CACHE.clear()
    ts=lambda day:datetime(2026,1,day,12,tzinfo=timezone.utc)
    records=[('a','u1','purchase',1,100.,'South','mobile'),('b','u1','purchase',2,200.,'South','mobile'),
             ('c','u2','click',2,4.,'North','desktop'),('d','u3','sensor',2,50.,None,None),
             ('e','u2','purchase',2,300.,'North','mobile'),('f','u1','click',2,1.,'South','mobile')]
    silver=[];bronze=[]
    for i,(eid,uid,kind,day,value,region,device) in enumerate(records):
        event=dict(event_id=eid,user_id=uid,event_type=kind,event_ts=ts(day),value=value,topic='events.raw',partition=0,offset=i,kafka_ts=ts(3))
        silver.append(event)
        raw=json.dumps({'region':region,'device':device})
        bronze.append(dict(raw=raw,topic='events.raw',partition=0,offset=i,kafka_ts=ts(3)))
    bronze.append(dict(raw='{broken',topic='events.raw',partition=0,offset=6,kafka_ts=ts(3)))
    for name,data in [('silver',silver),('bronze',bronze),('quarantine',[dict(raw='{broken',topic='events.raw',partition=0,offset=6,kafka_ts=ts(3),reason='malformed_json')]),
        ('gold',[dict(window_start=ts(2),window_end=ts(2),event_type='purchase',events=2,users=1,total_value=500.)])]:
        write_deltalake(str(tmp_path/name),pa.Table.from_pylist(data))
    monkeypatch.setattr(api,'Settings',lambda:Settings(lake=str(tmp_path),metrics=str(tmp_path/'metrics')))
    return TestClient(api.app)


def test_catalog_recovers_source_dimensions_and_unknown(client):
    d=client.get('/client/catalog').json()
    assert d['records']==6 and set(d['region'])=={'South','North','Unknown'}
    assert set(d['device'])=={'mobile','desktop','Unknown'}
    timeline=client.get('/client/analytics').json()['timeline']
    assert sum(p['events'] for p in timeline)==6
    assert any(p['events']==0 for p in timeline)


def test_purchase_metrics_do_not_mix_sensor_units_and_compare_period(client):
    r=client.get('/client/analytics',params={'start':'2026-01-02T00:00:00Z','end':'2026-01-03T00:00:00Z'})
    assert r.status_code==200,r.text
    d=r.json();assert d['stats']['events']==5 and d['stats']['users']==3
    assert d['stats']['purchase_value']==500 and d['stats']['purchases']==2
    assert d['previous']['purchase_value']==100 and d['previous']['events']==1
    assert sum(x['events'] for x in d['timeline'])==5


def test_filters_are_consistent_across_metrics_and_event_pages(client):
    params={'region':'South','device':'mobile','event_type':'purchase'}
    d=client.get('/client/analytics',params=params).json()
    assert d['stats']['events']==2 and d['stats']['purchase_value']==300
    page=client.get('/client/events',params={**params,'limit':1,'offset':1}).json()
    assert page['total']==2 and len(page['rows'])==1 and page['rows'][0]['event_id']=='a'


def test_search_is_literal_and_parameterized(client):
    assert client.get('/client/events',params={'search':"' OR 1=1 --"}).json()['total']==0
    d=client.get('/client/events',params={'search':'u2'}).json()
    assert d['total']==2 and {x['event_id'] for x in d['rows']}=={'c','e'}
    assert client.get('/client/events',params={'order':'value;DROP TABLE silver'}).status_code==422


def test_empty_selection_and_bad_dates(client):
    d=client.get('/client/analytics',params={'region':'Absent'}).json()
    assert d['stats']['events']==0 and d['stats']['purchase_value']==0 and d['timeline']==[]
    assert client.get('/client/analytics',params={'start':'2026-01-03','end':'2026-01-01T00:00:00Z'}).status_code==422


def test_quality_uses_ingestion_history_and_searchable_payload(client):
    d=client.get('/client/quality').json()
    assert d['raw']==7 and d['clean']==6 and d['rejected']==1
    assert d['reasons']==[{'reason':'malformed_json','events':1}]
    assert client.get('/client/quarantine',params={'reason':'malformed_json','search':'broken'}).json()['total']==1
    assert client.get('/client/quarantine',params={'reason':"' OR 1=1 --"}).json()['total']==0


def test_gold_uses_window_counts_and_preserves_user_semantics(client):
    r=client.get('/client/gold',params={'event_type':'purchase'})
    assert r.status_code==200,r.text
    d=r.json();assert d['stats']['events']==2 and d['stats']['peak_window_users']==1
    assert d['series'][0]['peak_window_users']==1 and len(d['rows'])==1
    assert client.get('/client/gold',params={'event_type':'click'}).json()['stats']['groups']==0


def test_schema_reports_actual_columns(client):
    assert {'column':'event_id','type':'string'} in client.get('/client/schema').json()['silver']


def test_export_escapes_formula_text_and_report_html(client):
    from app.client_ui import csv_bytes,report_html
    assert "'=danger" in csv_bytes([{'id':'=danger'}]).decode('utf-8-sig')
    d=client.get('/client/analytics').json()
    report=report_html(d,'<script>x</script>','<img src=x> ',{})
    assert '<script>' not in report and '&lt;script&gt;' in report
    assert 'source value units' in report and 'synthetic' in report
