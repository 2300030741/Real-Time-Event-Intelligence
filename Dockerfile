FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl tini && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app SPARK_LOCAL_IP=127.0.0.1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Resolve connector jars at build time, so a restart does not need Maven access.
RUN python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; s=configure_spark_with_delta_pip(SparkSession.builder.master('local[1]').config('spark.jars.ivy','/opt/ivy').config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension').config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog'),extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6']).getOrCreate(); s.stop()"
COPY . .
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "app.pipeline"]
