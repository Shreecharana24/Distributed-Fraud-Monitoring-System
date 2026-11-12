#!/usr/bin/env bash
set -euo pipefail
RUN_ID=${1:-run1}
shift || true
export SPARK_DRIVER_HOST=vm2
exec /opt/spark/bin/spark-submit \
  --master spark://vm2:7077 \
  --deploy-mode client \
  --conf spark.driver.host=vm2 \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=37111 \
  --conf spark.blockManager.port=37112 \
  --conf spark.executor.memory=768m \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=2 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=hdfs://vm3:9000/warehouse \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0 \
  /app/fraud_pipeline.py --run-id "$RUN_ID" "$@"
