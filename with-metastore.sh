#!/bin/bash
# Runs a Spark command with the Hive metastore kept in the Postgres database "metastore". metastore-init creates its
# tables with Hive's schema script; schema verification makes Spark refuse a missing or different schema instead of
# creating tables on first use, which deadlocked on Postgres.
# Starts the Spark Connect server (entrypoint.sh connect): the Declarative Pipelines need a catalog that outlives the
# run, since with the default in-memory catalog the second run fails because the table folders already exist.
# Tables go to <WAREHOUSE_PATH>/<database>.db/<table>: s3a://lakehouse/warehouse, the bucket of the object storage.
exec "$@" \
  --conf spark.sql.catalogImplementation=hive \
  --conf "spark.sql.warehouse.dir=${WAREHOUSE_PATH:-s3a://lakehouse/warehouse}" \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:postgresql://postgres/metastore \
  --conf spark.hadoop.javax.jdo.option.ConnectionDriverName=org.postgresql.Driver \
  --conf spark.hadoop.javax.jdo.option.ConnectionUserName=airflow \
  --conf "spark.hadoop.javax.jdo.option.ConnectionPassword=${POSTGRES_PASSWORD:-airflow}" \
  --conf spark.hadoop.hive.metastore.schema.verification=true
