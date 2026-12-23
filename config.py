import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092,localhost:29092,localhost:39092")
    lake: str = os.getenv("LAKE_ROOT", "/data/paper/lake")
    checkpoints: str = os.getenv("CHECKPOINT_ROOT", "/data/paper/checkpoints")
    metrics: str = os.getenv("METRICS_ROOT", "/data/paper/metrics")
    trigger: str = os.getenv("TRIGGER", "5 seconds")
    watermark: str = os.getenv("WATERMARK", "10 minutes")
    window: str = os.getenv("WINDOW", "1 minute")
    master: str = os.getenv("SPARK_MASTER", "local[2]")
    max_offsets: int = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "1000000"))
    executor_cores: int = int(os.getenv("EXECUTOR_CORES", "2"))
    total_cores: int = int(os.getenv("TOTAL_EXECUTOR_CORES", "2"))
    sql_url: str = os.getenv("SPARK_SQL_URL", "http://pipeline:8090")
    internal_key: str = os.getenv("INTERNAL_API_KEY", "event-intelligence-local")
    sql_timeout: int = int(os.getenv('SQL_TIMEOUT_SECONDS','120'))
    kafka_monitor: bool = os.getenv('KAFKA_MONITOR_ENABLED','0')=='1'


def duration_seconds(value):
    number, unit = value.strip().split()[:2]
    scales = {"second": 1, "minute": 60, "hour": 3600}
    return float(number) * scales[unit.rstrip("s")]


TYPES = ("page_view", "click", "purchase", "sensor")
