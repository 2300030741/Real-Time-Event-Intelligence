"""Capture actual broker replication and Spark executor topology."""
import json
import time
from pathlib import Path
import requests
from confluent_kafka.admin import AdminClient
from app.config import Settings


def run(output='/data/paper/reports/cluster.json'):
    metadata=AdminClient({'bootstrap.servers':Settings().kafka}).list_topics(timeout=30)
    topics={}
    for name in ['events.raw','events.dlq','events.dlq.commits']:
        partitions=metadata.topics[name].partitions
        topics[name]={'partitions':len(partitions),'replicas':sorted({len(p.replicas) for p in partitions.values()}),
            'in_sync_replicas':sorted({len(p.isrs) for p in partitions.values()})}
    master=requests.get('http://spark-master:8080/json/',timeout=15).json()
    result={'evidence_kind':'live_cluster_metadata','brokers':len(metadata.brokers),'topics':topics,
        'spark_master':master['url'],'workers':master['aliveworkers'],'cores':master['cores'],
        'applications':master.get('activeapps',[]),'measured_at':time.time()}
    assert result['brokers']==3
    assert topics['events.raw']['partitions']==32
    assert topics['events.raw']['replicas']==[3]
    assert min(topics['events.raw']['in_sync_replicas'])>=2
    assert result['workers']>=1
    path=Path(output);path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2))


if __name__=='__main__':run()
