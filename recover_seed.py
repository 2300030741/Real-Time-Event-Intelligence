"""Reconcile uncertain Kafka acknowledgements and send only missing valid IDs.

Use while the producer is stopped. This never deletes source or lake data.
"""
import argparse,gzip,json,time,uuid
from pathlib import Path
from collections import Counter
from confluent_kafka import Consumer,TopicPartition,KafkaError,OFFSET_BEGINNING
from app.config import Settings
from app.contract import validate
from app.producer import send


def run(directory,repair):
    directory=Path(directory)
    manifest=json.loads((directory/'visual-manifest.json').read_text())
    prefix=manifest['run']+'-'
    expected={};expected_payloads=Counter()
    with gzip.open(directory/'visual-events.jsonl.gz','rt',encoding='utf-8') as handle:
        for line in handle:
            expected_payloads[line.rstrip('\n')]+=1
            event,reason=validate(line)
            if not reason:expected.setdefault(event['event_id'],line.rstrip('\n'))
    print(f"Expected {len(expected):,} valid unique IDs",flush=True)
    consumer=Consumer({'bootstrap.servers':Settings().kafka,'group.id':'visual-recovery-'+uuid.uuid4().hex[:8],
        'enable.auto.commit':False,'enable.partition.eof':True,'isolation.level':'read_committed',
        'queued.max.messages.kbytes':32768})
    observed=set();observed_payloads=Counter();eof=set();total=0
    try:
        metadata=consumer.list_topics('events.raw',timeout=60)
        partitions=sorted(metadata.topics['events.raw'].partitions)
        consumer.assign([TopicPartition('events.raw',p,OFFSET_BEGINNING) for p in partitions])
        deadline=time.monotonic()+900
        while len(eof)<len(partitions) and time.monotonic()<deadline:
            for message in consumer.consume(1000,timeout=1):
                if message.error():
                    if message.error().code()==KafkaError._PARTITION_EOF:eof.add(message.partition())
                    else:raise RuntimeError(message.error())
                    continue
                eof.discard(message.partition());total+=1
                raw=message.value()
                decoded=raw.decode('utf-8',errors='replace')
                if decoded in expected_payloads:observed_payloads[decoded]+=1
                if prefix.encode() not in raw:continue
                event,reason=validate(raw)
                if not reason and event['event_id'] in expected:observed.add(event['event_id'])
        if len(eof)!=len(partitions):raise TimeoutError('Source snapshot did not reach every partition end')
    finally:consumer.close()
    missing=sorted(set(expected)-observed)
    missing_payloads=expected_payloads-observed_payloads
    result={'run':manifest['run'],'source_records_scanned':total,'expected_unique_valid_ids':len(expected),
        'observed_unique_valid_ids_before_repair':len(observed),'missing_unique_valid_ids':len(missing),
        'expected_source_records':sum(expected_payloads.values()),'missing_source_occurrences':sum(missing_payloads.values()),
        'repair_delivered':0,'status':'complete' if not missing_payloads else 'missing'}
    print(json.dumps(result),flush=True)
    if repair and missing_payloads:
        result['repair_delivered']=send(raw for raw,count in missing_payloads.items() for _ in range(count))
        result['status']='repair_delivered'
    target=Path('/data/paper/reports/visual-source-recovery.json')
    target.parent.mkdir(parents=True,exist_ok=True);target.write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--directory',default='/data/paper/datasets');p.add_argument('--repair',action='store_true')
    a=p.parse_args();run(a.directory,a.repair)
