"""Measured workload campaign; never substitutes simulations for observations."""
import argparse
import json
import time
import uuid
from datetime import datetime,timezone
from pathlib import Path
import requests
from app.producer import generate,send
from app.contract import validate


def run(count,rate,seed,output):
    identity='benchmark-'+uuid.uuid4().hex[:10]
    started=time.monotonic()
    # Prefix IDs to permit server-side reconciliation without transferring
    # one million IDs in a SQL request. Workload payloads are not retained twice.
    expected=set();invalid=0;delivered=0
    def records():
        nonlocal invalid,delivered
        for raw in generate(count,seed,run_id=identity):
            event,reason=validate(raw)
            if reason:invalid+=1
            else:
                item=json.loads(raw)
                item['event_id']=identity+'-'+item['event_id']
                expected.add(item['event_id'])
                raw=json.dumps(item)
            delivered+=1
            yield raw
    send(records(),rate=rate)
    delivery_seconds=time.monotonic()-started
    sql=f"SELECT COUNT(*) FROM silver WHERE event_id LIKE '{identity}-%'"
    observed=0
    deadline=time.monotonic()+1800
    snapshots=[]
    while time.monotonic()<deadline:
        response=requests.post('http://localhost:8000/sql',json={'sql':sql},timeout=150)
        if response.ok:
            observed=response.json()['rows'][0][0]
            metric=requests.get('http://localhost:8000/monitoring',timeout=150).json()
            snapshots.append({'elapsed_seconds':time.monotonic()-started,'silver_rows':observed,
                'kafka_offset_lag':metric['kafka_offset_lag'],'latest_batch':metric['latest']})
            if observed==len(expected):break
        time.sleep(10)
    if observed!=len(expected):raise AssertionError((observed,len(expected)))
    elapsed=time.monotonic()-started
    result={'evidence_kind':'physical_docker_measurement','run':identity,'seed':seed,'source_records':delivered,
        'offered_rate':rate,'delivery_seconds':delivery_seconds,'elapsed_seconds':elapsed,'unique_valid_expected':len(expected),
        'unique_valid_observed':observed,'invalid_input':invalid,'observed_completed_unique_ids_per_second':observed/elapsed,
        'note':'Finite-workload completion rate, including startup/polling; not sustained maximum capacity.',
        'observations':snapshots,'recorded_at':datetime.now(timezone.utc).isoformat()}
    path=Path(output);path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(result,indent=2))
    print(json.dumps({k:v for k,v in result.items() if k!='observations'},indent=2))


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,default=10000);p.add_argument('--rate',type=float,default=100)
    p.add_argument('--seed',type=int,default=13);p.add_argument('--output',default='/data/paper/reports/physical-benchmark.json')
    a=p.parse_args();run(a.count,a.rate,a.seed,a.output)
