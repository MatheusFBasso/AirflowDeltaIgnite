# Sourced by every Spark command in both images: spark-submit, pyspark, the worker. Spark itself reads
# SPARK_WORKER_CORES/MEMORY, SPARK_EXECUTOR_CORES/MEMORY and SPARK_DRIVER_MEMORY from the environment, where .env may
# say 'auto': this turns 'auto' into the sizes planned for this machine (etl/common/resources.py), so a spark-submit
# typed in a container sizes itself as the DAG tasks do instead of failing with -Xmxauto.
eval "$(python3 /opt/spark/resources.py 2>/dev/null)"
