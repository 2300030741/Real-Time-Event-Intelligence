"""Measured latency, source-offset lag, operator state, and routed alerts."""
import json
import os
import time
from pathlib import Path
import requests
from concurrent.futures import wait
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient,OffsetSpec

_OFFSET_CACHE={'attempt':0,'time':0,'offsets':None,'client':None}


def _latest_offsets(cfg):
    now=time.monotonic()
    if now-_OFFSET_CACHE['attempt']<10:
        return _OFFSET_CACHE['offsets'] if now-_OFFSET_CACHE['time']<30 else None
    _OFFSET_CACHE['attempt']=now
    try:
        client=_OFFSET_CACHE['client']
        if client is None:
            client=AdminClient({'bootstrap.servers':cfg.kafka})
            _OFFSET_CACHE['client']=client
        metadata=client.list_topics('events.raw',timeout=3)
        partitions=metadata.topics['events.raw'].partitions
        futures=client.list_offsets({TopicPartition('events.raw',p):OffsetSpec.latest() for p in partitions},request_timeout=3)
        done,pending=wait(list(futures.values()),timeout=3)
        if pending:return None
        values={str(part.partition):future.result().offset for part,future in futures.items()}
        _OFFSET_CACHE.update({'time':time.monotonic(),'offsets':{'events.raw':values}})
        return _OFFSET_CACHE['offsets']
    except Exception:return None


def _committed_offsets(cfg):
    root=Path(cfg.checkpoints)/'bronze'
    commits=[int(p.name) for p in (root/'commits').glob('*') if p.name.isdigit()]
    if not commits:return {}
    try:
        lines=(root/'offsets'/str(max(commits))).read_text().splitlines()
        return json.loads(lines[-1])
    except (OSError,ValueError):return {}


def measurements(cfg):
    root=Path(cfg.metrics)
    try:
        status=json.loads((root/'pipeline.json').read_text())
    except (OSError,ValueError):
        status={'state':'starting','queries':[]}
    batches=[]
    for path in sorted((root/'batches').glob('*.json'))[-120:]:
        try:batches.append(json.loads(path.read_text()))
        except (OSError,ValueError):continue
    points=[]
    committed=_committed_offsets(cfg)
    lag=state_bytes=late_dropped=0
    for item in status.get('queries',[]):
        progress=item.get('progress') or {}
        for source in progress.get('sources',[]):
            end=source.get('endOffset') or {}
            latest=source.get('latestOffset') or end
            if isinstance(end,str):
                try:end=json.loads(end)
                except ValueError:end={}
            if isinstance(latest,str):
                try:latest=json.loads(latest)
                except ValueError:latest={}
            if source.get('description','').startswith('Kafka'):
                committed=end
                for topic,partitions in latest.items():
                    if isinstance(partitions,dict):
                        lag+=sum(max(0,int(value)-int(end.get(topic,{}).get(part,value))) for part,value in partitions.items())
        for operator in progress.get('stateOperators',[]):
            state_bytes+=operator.get('memoryUsedBytes',0)
            late_dropped+=operator.get('numRowsDroppedByWatermark',0)
        points.append({'query':item['name'],'batch_id':progress.get('batchId'),
            'input_rate':progress.get('inputRowsPerSecond',0),'processing_rate':progress.get('processedRowsPerSecond',0),
            'batch_duration_ms':progress.get('durationMs',{}).get('triggerExecution',0),
            'event_time':progress.get('eventTime',{}),'state':progress.get('stateOperators',[])})
    latest=batches[-1] if batches else {}
    live=_latest_offsets(cfg) if cfg.kafka_monitor else None
    if live is not None:
        lag=sum(max(0,int(value)-int(committed.get(topic,{}).get(part,0)))
            for topic,parts in live.items() for part,value in parts.items())
    return {'batches':batches,'latest':latest,'queries':points,'kafka_offset_lag':lag,
        'lag_is_live':live is not None,
        'state_store_bytes':state_bytes,'late_dropped_last_gold_batch':late_dropped,
        'heartbeat_age_seconds':time.time()-status.get('heartbeat',0),
        'latency_boundary':'Kafka record timestamp to completed silver Delta commit'}


def evaluate_alerts(metrics, quality_rate=0):
    alerts=[]
    samples=[b['commit_latency_seconds'].get('p95') for b in metrics['batches'] if b.get('commit_latency_seconds',{}).get('p95') is not None]
    if len(samples)>=3:
        baseline=sorted(samples[:10])[len(samples[:10])//2]
        threshold=baseline*1.25+.5
        if samples[-1]>threshold:
            alerts.append({'key':'latency','severity':'warning','message':f'p95 commit latency {samples[-1]:.2f}s exceeds measured baseline threshold {threshold:.2f}s'})
    if metrics['kafka_offset_lag']>0:
        alerts.append({'key':'lag','severity':'warning','message':f"Kafka source has {metrics['kafka_offset_lag']:,} queued offsets"})
    if metrics['heartbeat_age_seconds']>45:
        alerts.append({'key':'pipeline','severity':'critical','message':'Streaming heartbeat is stale'})
    if quality_rate>.05:
        alerts.append({'key':'data-quality','severity':'warning','message':f'{quality_rate:.1%} of source records are quarantined'})
    return alerts


def route_alerts(alerts, cfg):
    """Persist local on-call inbox; optionally route to a configured webhook.

    No external messages are sent unless the operator supplies an endpoint.
    Delivery is retried with a stable event key and a five-minute cooldown.
    """
    root=Path(cfg.metrics)/'alerts'
    root.mkdir(parents=True,exist_ok=True)
    history=root/'notifications.jsonl'
    now=time.time()
    for alert in alerts:
        marker=root/(alert['key']+'.json')
        try:last=json.loads(marker.read_text())
        except (OSError,ValueError):last={}
        if now-last.get('timestamp',0)<300:
            continue
        event={**alert,'timestamp':now,'id':f"{alert['key']}:{int(now//300)}",'route':'local-on-call-inbox'}
        endpoint=os.getenv('ALERT_WEBHOOK_URL')
        if endpoint:
            try:
                response=requests.post(endpoint,json=event,timeout=5,headers={'Idempotency-Key':event['id']})
                response.raise_for_status()
                event['route']='webhook'
            except requests.RequestException as exc:
                event['delivery_error']=str(exc)
        with history.open('a',encoding='utf-8') as handle:handle.write(json.dumps(event)+'\n')
        if 'delivery_error' not in event:
            marker.write_text(json.dumps(event))
    return alerts
