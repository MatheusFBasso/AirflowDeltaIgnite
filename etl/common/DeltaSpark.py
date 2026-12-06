from pathlib import Path
from typing import Dict, List

from pyspark.sql import SparkSession

from .paths import WAREHOUSE_PATH
from .utils import log


class DeltaSpark:
    """SparkSession with Delta Lake; can also register the warehouse tables in the session catalog."""

    DEFAULT_APP_NAME = 'PySparkDelta'
    DEFAULT_WAREHOUSE = WAREHOUSE_PATH

    _SPARK_CONFIGS = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    }

    _SPARK_CONFIGS_SET = {
        "spark.databricks.delta.retryCommitAttempts": "10",
        "spark.databricks.delta.retry.maxAttempts": "5",
        "spark.databricks.delta.retriesOnMetadataChangedException": "true",
        # timestamps are computed and shown in UTC whatever the machine's time zone (local times use explicit zones)
        "spark.sql.session.timeZone": "UTC",
    }

    def __init__(self, app_name: str = DEFAULT_APP_NAME, warehouse_dir: str = DEFAULT_WAREHOUSE):
        self._app_name = app_name
        self._warehouse_path = Path(warehouse_dir)

    def initialize(self, recover_metadata: bool = False) -> SparkSession:
        builder = SparkSession.builder.appName(self._app_name)
        for key, value in self._SPARK_CONFIGS.items():
            builder.config(key, value)
        spark = builder.getOrCreate()
        for key, value in self._SPARK_CONFIGS_SET.items():
            spark.conf.set(key, value)
        log(f'SPARK | {self._app_name} | Delta session ready')
        if recover_metadata:
            self._recover_metadata_tree(spark)
        return spark

    def _recover_metadata_tree(self, spark: SparkSession) -> None:
        """Registers every <layer>.db/<table> folder of the warehouse as <layer>.<table> in the session catalog."""
        if not self._warehouse_path.exists():
            log(f'Warehouse path {self._warehouse_path} does not exist. Skipping recovery.')
            return
        for db_path in self._warehouse_path.glob('*.db'):
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_path.stem} LOCATION '{db_path.as_posix()}'")
            for table_path in [p for p in db_path.iterdir() if p.is_dir()]:
                try:
                    spark.sql(f"CREATE TABLE IF NOT EXISTS {db_path.stem}.{table_path.name} "
                              f"USING DELTA LOCATION '{table_path.as_posix()}'")
                    log(f'  {db_path.stem}.{table_path.name}')
                except Exception as e:
                    log(f'  {db_path.stem}.{table_path.name} | FAILED: {e}')

    @staticmethod
    def get_dbs_tables(spark: SparkSession) -> Dict[str, List[str]]:
        """Returns {database: [tables]} registered in the session catalog, without 'default'."""
        databases = [row.namespace for row in spark.sql("SHOW DATABASES").collect() if row.namespace != 'default']
        return {db: [row.tableName for row in spark.sql(f"SHOW TABLES IN {db}").collect()] for db in databases}
