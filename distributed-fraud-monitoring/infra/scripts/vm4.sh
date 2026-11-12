#!/usr/bin/env bash
set -euo pipefail
export SPARK_WORKER_MEMORY=1g SPARK_WORKER_CORES=1
/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://vm2:7077 --webui-port 8081 > /tmp/spark-worker.log 2>&1 &
exec streamlit run /dashboard/dashboard.py --server.port=8501 --server.address=0.0.0.0 --server.headless=true
