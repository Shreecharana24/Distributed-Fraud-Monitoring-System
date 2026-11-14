FROM ubuntu:22.04
ARG DEBIAN_FRONTEND=noninteractive
ARG SPARK_VERSION=3.5.9
ARG HADOOP_VERSION=3.4.1
ARG KAFKA_VERSION=3.9.1

RUN apt-get update && apt-get install -y --no-install-recommends \
  openjdk-17-jdk-headless python3 python3-pip curl ca-certificates procps \
  netcat-openbsd iproute2 tini bash jq && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/opt/spark HADOOP_HOME=/opt/hadoop KAFKA_HOME=/opt/kafka
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH="/opt/spark/bin:/opt/hadoop/bin:/opt/kafka/bin:${PATH}"

# 1. Install Spark (separate cached layer)
RUN set -eux; \
  curl -f#L --retry 4 "https://dlcdn.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" | tar -xz -C /opt; \
  mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark

# 2. Install Hadoop (separate cached layer)
RUN set -eux; \
  curl -f#L --retry 4 "https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" | tar -xz -C /opt; \
  mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop

# 3. Install Kafka (separate cached layer - fetched from archive.apache.org)
RUN set -eux; \
  curl -f#L --retry 4 "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz" | tar -xz -C /opt; \
  mv "/opt/kafka_2.13-${KAFKA_VERSION}" /opt/kafka

RUN python3 -m pip install --no-cache-dir 'kafka-python>=2.0,<3' 'streamlit>=1.38,<2' 'pandas>=2.0,<3' 'pytest>=8,<10'

COPY infra/config/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY infra/config/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml
COPY infra/scripts/ /opt/fraud-infra/
RUN chmod +x /opt/fraud-infra/*.sh

WORKDIR /work
ENTRYPOINT ["/usr/bin/tini","--"]
CMD ["bash"]
