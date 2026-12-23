"""Create a six-hour history and send it through Kafka, never directly to charts."""
import argparse
import gzip
import json
import time
from pathlib import Path
from app.datasets import save_visuals
from app.producer import send
from app.api import query as snapshot_query


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--count",type=int,default=100000)
    parser.add_argument("--run",default="visual-demo")
    parser.add_argument("--directory",default="/data/paper/datasets")
    parser.add_argument("--generate-only",action="store_true")
    parser.add_argument('--reuse',action='store_true',help='Reuse the generated payloads and timestamps for a delivery retry')
    args=parser.parse_args()
    if args.generate_only:
        print(json.dumps(save_visuals(args.directory,args.count,run=args.run)),flush=True)
        return
    # Re-running the same dataset name would create new source records. Require
    # an explicit new run name rather than silently duplicating the demo lake.
    query=f"SELECT COUNT(DISTINCT event_id) AS ids FROM silver WHERE event_id LIKE '{args.run}-%'"
    existing=snapshot_query(query,('silver',))[0]['ids']
    if existing:
        manifest_path=Path(args.directory)/'visual-manifest.json'
        prior=json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
        if prior.get('run')==args.run and prior.get('unique_valid_ids')==existing:
            print('Dataset already fully loaded; preserving it. Use a new --run to add another dataset.',flush=True)
            return
        raise RuntimeError('An incomplete dataset with this run name exists. Use a new --run name to load a complete dataset.')
    manifest_path=Path(args.directory)/'visual-manifest.json'
    if args.reuse and manifest_path.exists():
        manifest=json.loads(manifest_path.read_text())
        if manifest.get('run')!=args.run or manifest.get('records')!=args.count:
            raise ValueError('Existing manifest does not match --run and --count')
    else:
        manifest=save_visuals(args.directory,args.count,run=args.run)
    print(json.dumps(manifest),flush=True)
    with gzip.open(Path(args.directory)/"visual-events.jsonl.gz","rt",encoding="utf-8") as handle:
        sent=send((line.rstrip('\n') for line in handle))
    print(f"Delivered {sent:,} records to Kafka; waiting for silver reconciliation",flush=True)
    deadline=time.monotonic()+1800
    while time.monotonic()<deadline:
        observed=snapshot_query(query,('silver',))[0]['ids']
        print(f"Silver IDs: {observed:,}/{manifest['unique_valid_ids']:,}",flush=True)
        if observed==manifest["unique_valid_ids"]:
            result={"status":"passed","sent":sent,"unique_ids_reconciled":observed}
            Path(args.directory,"load-result.json").write_text(json.dumps(result,indent=2))
            print(json.dumps(result),flush=True)
            return
        time.sleep(15)
    raise TimeoutError("Dataset did not reconcile within 30 minutes")


if __name__=="__main__":main()
