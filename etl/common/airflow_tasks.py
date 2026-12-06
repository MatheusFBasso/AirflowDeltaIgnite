from datetime import timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from common.paths import ETL_PATH
from common.resources import settings

# Every DAG uses these: the extract tasks call external APIs, and the writes tolerate a rerun
DEFAULT_ARGS = {'retries': 2, 'retry_delay': timedelta(seconds=30)}

DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.debug.maxToStringFields": "1000",
    # Compacts small files right after a write, inside the writing job, so no table gets a second writer
    "spark.databricks.delta.autoCompact.enabled": "true",
}


def spark_task(task_id: str, app: str, args: list[str], name: str, **kwargs) -> SparkSubmitOperator:
    """
    SparkSubmitOperator with the project defaults.

    Args:
        task_id: Airflow task id.
        app: script path relative to the etl folder, e.g. 'olist/transformations/silver_to_delta.py'.
        args: arguments passed to the script.
        name: Spark application name.
        **kwargs: any other SparkSubmitOperator/BaseOperator argument (retries, num_executors...).

    Resources: SPARK_EXECUTOR_CORES, SPARK_EXECUTOR_MEMORY and SPARK_DRIVER_MEMORY from .env, or sized from the
    machine when 'auto' (common/resources.py). Each task gets one executor, so up to 3 tasks run side by side.
    The Delta jars are already in the images, so no `packages` download is needed.
    """
    resources = settings()
    cores = int(resources['SPARK_EXECUTOR_CORES'])
    return SparkSubmitOperator(
        task_id=task_id,
        application=f'{ETL_PATH}/{app}',
        application_args=args,
        name=name,
        conn_id='spark_conn',
        deploy_mode='client',
        executor_cores=cores,
        total_executor_cores=cores,
        executor_memory=resources['SPARK_EXECUTOR_MEMORY'],
        driver_memory=resources['SPARK_DRIVER_MEMORY'],
        conf=DELTA_CONF,
        verbose=False,
        **kwargs,
    )
