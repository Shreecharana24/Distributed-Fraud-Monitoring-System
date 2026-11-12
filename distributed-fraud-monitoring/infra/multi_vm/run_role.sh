#!/usr/bin/env bash
# Run on an Ubuntu/Linux VM in the same private LAN as the other three VMs.
# Usage: SKIP_BUILD=1 ./infra/multi_vm/run_role.sh vm2 192.168.1.11 192.168.1.12 192.168.1.13 192.168.1.14
set -euo pipefail
if [ "$#" -ne 5 ]; then
 echo 'Usage: run_role.sh vm1|vm2|vm3|vm4 VM1_IP VM2_IP VM3_IP VM4_IP' >&2
 exit 2
fi
ROLE=$1; shift
case "$ROLE" in vm1|vm2|vm3|vm4) ;; *) echo "Unknown role: $ROLE" >&2; exit 2;; esac
for ip in "$@"; do
  if [[ ! "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "Invalid IPv4 address: $ip" >&2; exit 2
  fi
done
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
# Building the image is a separate step: run `docker build -f infra/Dockerfile -t fraud-lab:1.0 .`
# first, then start the role with SKIP_BUILD=1. Without SKIP_BUILD=1 the script builds, then starts.
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  docker build -f infra/Dockerfile -t fraud-lab:1.0 .
fi
args=(run -d --name "fraud-${ROLE}" --restart unless-stopped
  --network host --hostname "$ROLE"
  --add-host "vm1:$1" --add-host "vm2:$2" --add-host "vm3:$3" --add-host "vm4:$4"
  -e HADOOP_HOME=/opt/hadoop -e HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
  -e SPARK_HOME=/opt/spark -e PYSPARK_PYTHON=python3 -e PYSPARK_DRIVER_PYTHON=python3)
case "$ROLE" in
 vm1)
   args+=(-v fraud_kafka:/var/lib/kafka
     -v "$ROOT/app/producer.py:/opt/producer.py:ro" -v "$ROOT/data/input:/input:ro")
   ;;
 vm2)
   args+=(-v "$ROOT/app:/app:ro")
   ;;
 vm3)
   args+=(-v fraud_hdfs_name:/var/lib/hadoop/name -v fraud_hdfs_data:/var/lib/hadoop/data)
   ;;
 vm4)
   args+=(-v "$ROOT/dashboard:/dashboard:ro")
   ;;
esac
args+=(fraud-lab:1.0 "/opt/fraud-infra/${ROLE}.sh")
docker rm -f "fraud-${ROLE}" >/dev/null 2>&1 || true
docker "${args[@]}"
echo "Role ${ROLE} started. Check: docker logs -f fraud-${ROLE}"
