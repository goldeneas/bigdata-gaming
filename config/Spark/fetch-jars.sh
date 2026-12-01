#!/usr/bin/env bash
# Usage:   ./fetch-jars.sh
#          NS=bd-gr-07 ./fetch-jars.sh
set -euo pipefail

KNS=${NS:+-n $NS}
M=https://repo1.maven.org/maven2
DEST=/apps/spark/jars

#jars instead of packages, because some packages may caus errors while resolving
JARS=(
  # Kafka source/sink (Spark 3.5.3, Scala 2.12) - for the Kafka integration later
  org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar
  org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar
  org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar
  org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
  # Avro: read/write Avro in HDFS, from_avro / to_avro
  org/apache/spark/spark-avro_2.12/3.5.3/spark-avro_2.12-3.5.3.jar
  # HBase connector (built for Spark 3.3 / Scala 2.12) + HBase 2.6 client matching the server
  org/apache/hbase/connectors/spark/hbase-spark/1.0.1/hbase-spark-1.0.1.jar
  org/apache/hbase/connectors/spark/hbase-spark-protocol-shaded/1.0.1/hbase-spark-protocol-shaded-1.0.1.jar
  org/apache/hbase/hbase-shaded-mapreduce/2.6.6-hadoop3/hbase-shaded-mapreduce-2.6.6-hadoop3.jar
  io/opentelemetry/opentelemetry-api/1.49.0/opentelemetry-api-1.49.0.jar
  io/opentelemetry/opentelemetry-context/1.49.0/opentelemetry-context-1.49.0.jar
  io/opentelemetry/semconv/opentelemetry-semconv/1.29.0-alpha/opentelemetry-semconv-1.29.0-alpha.jar
  org/apache/yetus/audience-annotations/0.13.0/audience-annotations-0.13.0.jar
  org/apache/logging/log4j/log4j-slf4j-impl/2.20.0/log4j-slf4j-impl-2.20.0.jar   # SLF4J 1.x binder needed by hbase-spark on Spark 3.4+
)

kubectl $KNS exec hdfs-cli -- hdfs dfs -mkdir -p "$DEST"

for p in "${JARS[@]}"; do
  f=$(basename "$p")
  echo "-> $f"
  curl -fsSL --retry 3 "$M/$p" | kubectl $KNS exec -i hdfs-cli -- hdfs dfs -put -f - "$DEST/$f"
done

kubectl $KNS exec hdfs-cli -- hdfs dfs -ls -h "$DEST"
