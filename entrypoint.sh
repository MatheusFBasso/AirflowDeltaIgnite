#!/bin/bash

# Event logs of every Spark app go to this volume, also from the Airflow containers (user airflow)
mkdir -p /opt/spark/spark-events && chmod 1777 /opt/spark/spark-events

case "$1" in
  master)
    ${SPARK_HOME}/sbin/start-master.sh
    tail -f /dev/null  # Keep container running
    ;;
  worker)
    # SPARK_WORKER_CORES/MEMORY from .env, or sized from what Docker gives the container ('auto')
    eval "$(python3 /opt/spark/resources.py)"
    ${SPARK_HOME}/sbin/start-worker.sh spark://${SPARK_MASTER_HOST}:${SPARK_MASTER_PORT}
    tail -f /dev/null
    ;;
  history)
    ${SPARK_HOME}/sbin/start-history-server.sh
    tail -f /dev/null
    ;;
  connect)
    # Spark Connect server on the cluster (sc://spark-connect:15002); the Declarative Pipelines run as its clients.
    # One executor of 1 core at most, released after a minute idle so the batch jobs get the cores back.
    # In the foreground (SPARK_NO_DAEMONIZE), so `docker compose logs spark-connect` shows the server log.
    SPARK_NO_DAEMONIZE=1 with-metastore ${SPARK_HOME}/sbin/start-connect-server.sh \
      --conf spark.executor.cores=1 --conf spark.executor.memory=1g \
      --conf spark.dynamicAllocation.enabled=true --conf spark.dynamicAllocation.maxExecutors=1 \
      --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
      --conf spark.dynamicAllocation.shuffleTracking.timeout=120s
    ;;
  *)
    exec "$@"
    ;;
esac