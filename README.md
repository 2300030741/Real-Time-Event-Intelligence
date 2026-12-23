# Synthetic visual dataset

The visual dataset contains 100,000 events over six hours, with changing event mix, activity bursts, 20,000 possible users, varied transaction/sensor values, regions and device types. It includes 2% invalid records, approximately 1.5% duplicate records and 1% intentionally late records.

`visual-events.jsonl.gz` is a compressed JSON-lines payload stream. `visual-manifest.json` records exact expected counts and the seed. Every displayed event is loaded through Kafka and processed by Spark; charts do not contain fabricated measurements.

Regenerate with current timestamps and load it using:

```sh
docker compose exec -T api python scripts/seed.py --count 100000 --run visual-new
```

Use a new run name to load another dataset. Increase `--count` to 1000000 for a million-record workload. The packaged dataset is a reproducible reference sample; regenerating avoids old dates moving outside the dashboard's history range.
