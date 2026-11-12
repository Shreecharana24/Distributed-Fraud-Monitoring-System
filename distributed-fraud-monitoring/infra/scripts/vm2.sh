#!/usr/bin/env bash
set -euo pipefail
export SPARK_MASTER_HOST=vm2 SPARK_MASTER_PORT=7077 SPARK_MASTER_WEBUI_PORT=8080
export SPARK_DAEMON_MEMORY=768m
exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master --host vm2 --port 7077 --webui-port 8080
