#!/bin/bash
# Adds to $SPARK_HOME/jars what the Spark distribution lacks (both images run it at build time):
# Delta Lake, the Kafka source of Structured Streaming, the Postgres driver of the Hive metastore and the S3A
# connector of the object storage.
# Delta jars since 4.4 carry the Spark minor version in their name (delta-spark_4.2_2.13).
# kafka-clients and commons-pool2 are the versions in the pom of spark-sql-kafka 4.2.1.
set -euo pipefail
MAVEN=https://repo1.maven.org/maven2
SPARK_MINOR=${SPARK_VERSION%.*}
get() { curl -fsSL "$MAVEN/$1" -o "$SPARK_HOME/jars/${1##*/}"; }

get io/delta/delta-spark_${SPARK_MINOR}_2.13/$DELTA_VERSION/delta-spark_${SPARK_MINOR}_2.13-$DELTA_VERSION.jar
for jar in delta-storage delta-kernel-api delta-kernel-defaults delta-kernel-unitycatalog; do
  get io/delta/$jar/$DELTA_VERSION/$jar-$DELTA_VERSION.jar
done
for jar in spark-sql-kafka-0-10 spark-token-provider-kafka-0-10; do
  get org/apache/spark/${jar}_2.13/$SPARK_VERSION/${jar}_2.13-$SPARK_VERSION.jar
done
get org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar
get org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar
get org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar
# S3A: hadoop-aws of the Hadoop release inside Spark 4.2.1 (3.5.0), with the AWS SDK bundle (~690 MB) and the
# analytics accelerator at the versions of the Hadoop 3.5.0 pom
get org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar
get software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar
get software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar
