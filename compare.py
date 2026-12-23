"""Physical Spark baseline comparison using the same captured bronze records."""
import argparse
import json
import time
import uuid
from pathlib import Path
from pyspark.sql import functions as F,types as T
from app.config import Settings
from app.spark import session
from app.pipeline import initialize,process_batch


def run(output):
    source_cfg=Settings()
    spark=session('physical-baseline-comparison')
    base=Path(source_cfg.lake).parent/'evaluation'/('comparison-'+uuid.uuid4().hex[:8])
    cfg=Settings(lake=str(base),metrics=str(base/'metrics'))
    initialize(spark,cfg)
    source=spark.read.format('delta').load(source_cfg.lake+'/bronze').cache()
    try:
        began=time.monotonic()
        process_batch(source,0,cfg)
        proposed_seconds=time.monotonic()-began
        schema='event_id STRING,user_id STRING,event_type STRING,event_ts STRING,value DOUBLE'
        parsed=source.withColumn('e',F.from_json('raw',schema))
        naive=(parsed.filter('e.event_id IS NOT NULL').select('e.*'))
        began=time.monotonic()
        # Plain append deliberately has no transaction identifier or Delta log.
        plain=str(base/'plain-parquet')
        naive.write.mode('append').parquet(plain)
        naive_seconds=time.monotonic()-began
        input_count=source.count()
        count=naive.count()
        unique=naive.select('event_id').distinct().count()
        invalid=(naive.filter("user_id IS NULL OR trim(user_id)='' OR event_type NOT IN ('click','page_view','purchase','sensor') OR to_timestamp(event_ts) IS NULL OR value < 0 OR value IS NULL").count())
        proposed=spark.read.format('delta').load(cfg.lake+'/silver')
        quarantined=spark.read.format('delta').load(cfg.lake+'/quarantine')
        before=spark.read.parquet(plain).count()
        naive.write.mode('append').parquet(plain)  # Simulate replay after commit.
        result={'evidence_kind':'physical_spark_comparison','source_rows':input_count,
            'proposed':{'silver_rows':proposed.count(),'quarantined':quarantined.count(),
                'duplicate_ids':proposed.count()-proposed.select('event_id').distinct().count(),
                'elapsed_seconds':proposed_seconds},
            'naive_baseline':{'silver_rows':count,'duplicate_ids':count-unique,
                'malformed_admitted':invalid,'silently_discarded':input_count-count,'elapsed_seconds':naive_seconds},
            'plain_sink_replay':{'before':before,'after':spark.read.parquet(plain).count(),'duplicated':count},
            'note':'Static comparison on captured Kafka bronze data; not a sustainable streaming throughput benchmark.'}
        Path(output).parent.mkdir(parents=True,exist_ok=True)
        Path(output).write_text(json.dumps(result,indent=2))
        print(json.dumps(result,indent=2))
    finally:
        source.unpersist();spark.stop()


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--output',default='/data/paper/reports/physical-comparison.json')
    args=p.parse_args();run(args.output)
