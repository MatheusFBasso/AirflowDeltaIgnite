#!/bin/bash

# Event logs of every Spark app go to this volume, also from the Airflow containers (user airflow)
mkdir -p /opt/spark/spark-events && chmod 1777 /opt/spark/spark-events

case "$1" in
  master)
    ${SPARK_HOME}/sbin/start-master.sh
    tail -f /dev/null  # Keep container running
    ;;
  worker)
    ${SPARK_HOME}/sbin/start-worker.sh spark://${SPARK_MASTER_HOST}:${SPARK_MASTER_PORT}
    tail -f /dev/null
    ;;
  history)
    ${SPARK_HOME}/sbin/start-history-server.sh
    tail -f /dev/null
    ;;
  *)
    exec "$@"
    ;;
esac