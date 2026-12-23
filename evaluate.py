"""Controlled model from Sections IV-B–K; outputs are explicitly simulated.

Default evaluation includes 1M-event quality runs, naive baseline, plain-sink
ablation, 300 crash phases, executor/trigger/skew/watermark/cost sweeps.
No simulated values are used as dashboard telemetry or hardware measurements.
"""
import argparse
import json
import platform
from collections import deque
from pathlib import Path
import numpy as np


def weighted_percentile(values,weights,q):
    if not values:return None
    order=np.argsort(values)
    values=np.asarray(values)[order]
    cumulative=np.cumsum(np.asarray(weights)[order])
    return float(values[min(np.searchsorted(cumulative,q*cumulative[-1]),len(values)-1)])


def model(rate,executors=8,trigger=5,duration=300,seed=1,validation=.15,skew=0,fault=None):
    rng=np.random.default_rng(seed)
    slots=rng.poisson(rate*.1,int(duration*10))
    # rho is the reference/proposed rate. Zero validation cost recovers the
    # deliberately naive baseline's 15% cheaper per-record service time.
    capacity=min(2*executors,32)*9000/(1+.02*(executors-1))*(1.15/(1+validation))*(1-skew)
    queue=deque()
    cursor=0
    start=0.
    scheduled=0.
    values=[];weights=[];completed=0
    timeline=[]
    fault_applied=False
    while start<duration:
        if fault and start>=120 and not fault_applied:
            start+={'driver_restart':25,'broker_restart':12,'executor_loss':6}[fault]
            fault_applied=True
        stop=min(int(start*10)+1,len(slots))
        for i in range(cursor,stop):
            if slots[i]:queue.append([i*.1,int(slots[i])])
        cursor=stop
        remaining=1000000
        picked=[]
        while queue and remaining:
            arrival,n=queue[0]
            take=min(n,remaining)
            picked.append((arrival,take))
            remaining-=take
            if take==n:queue.popleft()
            else:queue[0][1]-=take
        count=1000000-remaining
        effective=capacity*(7/8 if fault=='executor_loss' and 120<=start<150 else 1)
        finish=start+(.5+count/effective if count else 0)
        if finish>duration:
            for arrival,n in reversed(picked):queue.appendleft([arrival,n])
            break
        completed+=count
        if count:timeline.append({'commit_time':finish,'mean_latency':sum((finish-a)*n for a,n in picked)/count})
        for arrival,n in picked:
            if arrival>=min(60,duration/5):values.append(finish-arrival);weights.append(n)
        scheduled+=trigger
        start=max(scheduled,finish)
    backlog=int(sum(n for _,n in queue)+slots[cursor:].sum())
    return {'p50_seconds':weighted_percentile(values,weights,.5),
        'p95_seconds':weighted_percentile(values,weights,.95),
        'p99_seconds':weighted_percentile(values,weights,.99),
        'backlog':backlog,'completed':completed,'stable':backlog<=2*trigger*rate,
        'timeline':timeline if fault else []}


def throughput(executors,seed=1,validation=.15,skew=0):
    low,high=0.,min(2*executors,32)*9000*1.5
    for _ in range(13):
        offered=(low+high)/2
        result=model(offered,executors,duration=1200,seed=seed,validation=validation,skew=skew)
        if result['stable']:low=offered
        else:high=offered
    return low


def quality(n=1000000,seed=1,watermark=600):
    rng=np.random.default_rng(seed)
    category=rng.choice(4,n,p=[.955,.02,.015,.01])
    malformed=category==1;duplicate=category==2;late=category==3
    subtype=rng.integers(0,5,n)
    malformed_lost=malformed & (subtype<2)
    # Event time spans 100 seconds, so duplicate injection remains inside the
    # ten-minute state horizon. Late-record behavior uses previous-batch wm.
    event_time=np.arange(n)/10000.
    event_time[late]-=rng.uniform(30,1200,int(late.sum()))
    dropped=0;max_seen=float('-inf')
    for start in range(0,n,2000):
        stop=min(start+2000,n)
        valid=~malformed[start:stop] & ~duplicate[start:stop]
        times=event_time[start:stop]
        dropped+=int(((times<max_seen-watermark)&valid).sum())
        if valid.any():max_seen=max(max_seen,float(times[valid].max()))
    clean=int(n-malformed.sum()-duplicate.sum())
    return {'records':n,'malformed':int(malformed.sum()),'duplicates':int(duplicate.sum()),'late_injected':int(late.sum()),
        'proposed':{'quarantined':int(malformed.sum()),'malformed_in_silver':0,'silent_loss':0,'duplicate_rows':0,'silver_rows':clean,'late_excluded_gold':dropped},
        'naive_baseline':{'quarantined':0,'malformed_in_silver':int((malformed&~malformed_lost).sum()),
            'silent_loss':int(malformed_lost.sum()),'duplicate_rows':int(duplicate.sum()),'silver_rows':int(n-malformed_lost.sum())}}


def crashes(seed=1,injections=100):
    rng=np.random.default_rng(seed)
    source=[tuple(range(start,start+2000)) for start in range(0,100000,2000)]
    truth=set(range(100000))
    phases={}
    for phase in ['before_write','during_write','after_commit']:
        plain_duplicates=plain_lost=atomic_duplicates=atomic_lost=0
        for _ in range(injections):
            crash_batch=int(rng.integers(0,50))
            partial=int(rng.integers(1,2000))
            atomic={};plain=[]
            for batch,payload in enumerate(source):
                if batch==crash_batch:
                    if phase=='during_write':plain.extend(payload[:partial])
                    if phase=='after_commit':
                        atomic[batch]=payload
                        plain.extend(payload)
                    # Source checkpoint did not advance: re-execute this batch.
                if batch not in atomic:atomic[batch]=payload
                plain.extend(payload)
            atomic_rows=[identifier for payload in atomic.values() for identifier in payload]
            atomic_ids=set(atomic_rows);plain_ids=set(plain)
            atomic_lost+=len(truth-atomic_ids)
            atomic_duplicates+=len(atomic_rows)-len(atomic_ids)
            plain_lost+=len(truth-plain_ids)
            plain_duplicates+=len(plain)-len(plain_ids)
        phases[phase]={'injections':injections,'atomic_batch_id_sink':{'lost':atomic_lost,'duplicated':atomic_duplicates},
            'plain_append_sink':{'lost':plain_lost,'duplicated':plain_duplicates}}
    return phases


def run(output,quality_records=1000000):
    seeds=range(1,6)
    result={'evidence_kind':'simulation','environment':{'python':platform.python_version(),'numpy':np.__version__,'platform':platform.platform()},'parameters':{'rho':9000,'fixed_batch_seconds':.5,'coordination_penalty':.02,
        'cores_per_executor':2,'partitions':32,'max_offsets':1000000,'trigger_seconds':5,
        'watermark_minutes':10,'window_minutes':1,'latency_run_seconds':300,'throughput_run_seconds':1200,'seeds':list(seeds)},
        'latency':[],'scalability':[],'validation_cost':[],'trigger_sensitivity':[],
        'skew_sensitivity':[],'watermark_sensitivity':[]}
    for rate in [10000,25000,50000,75000,100000,125000,150000]:
        runs=[model(rate,seed=s) for s in seeds]
        result['latency'].append({'offered_events_per_second':rate,'runs':runs})
    for executors in [1,2,4,8,16]:
        values=[throughput(executors,s) for s in seeds]
        mean=float(np.mean(values))
        result['scalability'].append({'executors':executors,'events_per_second_mean':mean,
            'sample_stddev':float(np.std(values,ddof=1)),'assumed_cost_per_million_usd':.17*executors/(mean*3600/1e6)})
    for cost in [0,.10,.15,.20,.30]:
        result['validation_cost'].append({'cost':cost,'throughput':throughput(8,validation=cost),
            'latency_at_50k':model(50000,validation=cost)})
    for trigger in [1,2,5,10,20]:
        result['trigger_sensitivity'].append({'trigger_seconds':trigger,'result':model(50000,trigger=trigger)})
    for skew in [0,.2,.4,.6,.8]:
        result['skew_sensitivity'].append({'skew':skew,'throughput':throughput(8,skew=skew)})
    result['quality']=[quality(quality_records,s) for s in [1,2,3]]
    for delay in [60,300,600,1200,2400]:
        result['watermark_sensitivity'].append({'delay_seconds':delay,'quality':quality(quality_records,1,delay)})
    result['crash_injection']=crashes()
    result['fault_impact']={name:model(70000,fault=name) for name in ['executor_loss','driver_restart','broker_restart']}
    path=Path(output)
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(result,indent=2))
    print(json.dumps({'output':str(path),'kind':'simulation','quality_records_per_seed':quality_records,
        'quality_seeds':3,'atomic_crash_injections':300,'status':'complete'}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',default='/data/paper/reports/research-simulation.json')
    parser.add_argument('--quality-records',type=int,default=1000000)
    args=parser.parse_args()
    run(args.output,args.quality_records)
