import os

# Root of the volumes mounted in the containers (/opt/airflow). Override with PROJECT_PATH to run elsewhere.
BASE_PATH = os.getenv('PROJECT_PATH', '/opt/airflow')
ETL_PATH = f'{BASE_PATH}/etl'
RAW_PATH = f'{BASE_PATH}/data/raw_data'
WAREHOUSE_PATH = f'{BASE_PATH}/data/warehouse'


def table_path(layer: str, table: str) -> str:
    """Path of a Delta table, e.g. table_path('silver', 'brewery') -> <warehouse>/silver.db/brewery."""
    return f'{WAREHOUSE_PATH}/{layer}.db/{table}'
