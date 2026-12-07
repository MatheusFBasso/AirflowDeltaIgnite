import os

# Root of the volumes mounted in the containers (/opt/airflow). Override with PROJECT_PATH to run elsewhere.
BASE_PATH = os.getenv('PROJECT_PATH', '/opt/airflow')
ETL_PATH = f'{BASE_PATH}/etl'
RAW_PATH = f'{BASE_PATH}/data/raw_data'
# Delta tables: the lakehouse bucket of the object storage in docker-compose (s3a://lakehouse/warehouse), a local
# folder when WAREHOUSE_PATH is not set (tests, or a run outside the containers)
WAREHOUSE_PATH = os.getenv('WAREHOUSE_PATH', f'{BASE_PATH}/data/warehouse')
# Spark Connect server (docker-compose service spark-connect), where the Declarative Pipelines run
SPARK_CONNECT = os.getenv('SPARK_CONNECT', 'sc://spark-connect:15002')


def table_path(layer: str, table: str) -> str:
    """Path of a Delta table, e.g. table_path('silver', 'brewery') -> <warehouse>/silver.db/brewery."""
    return f'{WAREHOUSE_PATH}/{layer}.db/{table}'
