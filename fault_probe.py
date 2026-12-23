"""Persist a real fault workload and reconcile it after broker/worker recovery."""
import argparse
import json
import time
import uuid
from datetime import datetime,timezone
from pathlib import Path
import requests
from app.producer import send


def run(stage,name):
    path=Path('/data/paper/reports')/f'failure-{name}.json'
    path.parent.mkdir(parents=True,exist_ok=True)
    if stage=='send':
        run_id='fault-'+name+'-'+uuid.uuid4().hex[:8]
        rows=[json.dumps({'event_id':f'{run_id}-{i}','user_id':f'fault-user-{i%20}',
            'event_type':['click','purchase','page_view','sensor'][i%4],
            'event_ts':datetime.now(timezone.utc).isoformat(),'value':float(i%100)}) for i in range(100)]
        started=time.time()
        sent=send(rows)
        result={'kind':name,'evidence_kind':'physical_failure_test','run':run_id,
            'sent':sent,'started':started,'producer_delivery_seconds':time.time()-started}
        path.write_text(json.dumps(result,indent=2));print(json.dumps(result),flush=True)
        return
    result=json.loads(path.read_text())
    query=f"SELECT COUNT(*) FROM silver WHERE event_id LIKE '{result['run']}-%'"
    deadline=time.monotonic()+600
    while time.monotonic()<deadline:
        try:
            response=requests.post('http://localhost:8000/sql',json={'sql':query},timeout=150)
            if response.ok and response.json()['rows'][0][0]==result['sent']:
                result.update({'status':'passed','reconciled':result['sent'],'observed_recovery_seconds':time.time()-result['started']})
                path.write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2),flush=True)
                return
        except requests.RequestException:pass
        time.sleep(10)
    raise AssertionError('Failure fixture did not reconcile')


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('stage',choices=['send','verify']);p.add_argument('name',choices=['broker','executor'])
    a=p.parse_args();run(a.stage,a.name)
