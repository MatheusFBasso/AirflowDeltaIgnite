import os

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from common.paths import ETL_PATH

DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.debug.maxToStringFields": "1000",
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

    Resources come from SPARK_EXECUTOR_CORES, SPARK_EXECUTOR_MEMORY and SPARK_DRIVER_MEMORY (.env).
    The Delta jars are already in the images, so no `packages` download is needed.
    """
    cores = int(os.getenv('SPARK_EXECUTOR_CORES', '2'))
    return SparkSubmitOperator(
        task_id=task_id,
        application=f'{ETL_PATH}/{app}',
        application_args=args,
        name=name,
        conn_id='spark_conn',
        deploy_mode='client',
        executor_cores=cores,
        total_executor_cores=cores,
        executor_memory=os.getenv('SPARK_EXECUTOR_MEMORY', '2g'),
        driver_memory=os.getenv('SPARK_DRIVER_MEMORY', '1g'),
        conf=DELTA_CONF,
        verbose=False,
        **kwargs,
    )
