import os
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from .config import Settings


def session(name="event-intelligence", settings=None):
    cfg = settings or Settings()
    builder = (SparkSession.builder.appName(name).master(cfg.master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config('spark.sql.warehouse.dir',os.getenv('SPARK_WAREHOUSE','/data/paper/warehouse'))
        .config("spark.sql.shuffle.partitions", str(max(4,cfg.total_cores)))
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "30s")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "512m"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "512m"))
        .config("spark.executor.cores", str(cfg.executor_cores))
        .config("spark.cores.max", str(cfg.total_cores))
        .config("spark.jars.ivy", "/opt/ivy"))
    if cfg.master.startswith("spark://"):
        builder = (builder.config("spark.driver.host", "pipeline")
                   .config("spark.driver.bindAddress", "0.0.0.0")
                   .config("spark.driver.port", "7078")
                   .config("spark.blockManager.port", "7079"))
    spark = configure_spark_with_delta_pip(builder, extra_packages=[
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
