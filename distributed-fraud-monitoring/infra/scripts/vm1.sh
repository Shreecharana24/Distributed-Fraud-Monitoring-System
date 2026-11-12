#!/usr/bin/env bash
set -euo pipefail
mkdir -p /var/lib/kafka/logs
cat > /tmp/kraft.properties <<'CONF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@vm1:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=PLAINTEXT://vm1:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=/var/lib/kafka/logs
num.partitions=2
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
log.retention.hours=24
CONF
if [ ! -f /var/lib/kafka/logs/meta.properties ]; then
  /opt/kafka/bin/kafka-storage.sh format --cluster-id "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" --config /tmp/kraft.properties
fi
export KAFKA_HEAP_OPTS='-Xms256m -Xmx512m'
exec /opt/kafka/bin/kafka-server-start.sh /tmp/kraft.properties
