#!/usr/bin/env bash
set -euo pipefail
mkdir -p /var/lib/hadoop/name /var/lib/hadoop/data /tmp/hadoop-logs
if [ ! -f /var/lib/hadoop/name/current/VERSION ]; then
 /opt/hadoop/bin/hdfs namenode -format -nonInteractive
fi
export HADOOP_LOG_DIR=/tmp/hadoop-logs HADOOP_HEAPSIZE_MAX=512m
/opt/hadoop/bin/hdfs --daemon start namenode
/opt/hadoop/bin/hdfs --daemon start datanode
until /opt/hadoop/bin/hdfs dfs -ls / >/dev/null 2>&1; do sleep 2; done
# NameNode health by itself is insufficient; Iceberg cannot write without the DataNode.
until /opt/hadoop/bin/hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (1)'; do sleep 2; done
/opt/hadoop/bin/hdfs dfs -mkdir -p /warehouse /checkpoints
export SPARK_WORKER_MEMORY=1g SPARK_WORKER_CORES=1
exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://vm2:7077 --webui-port 8081
