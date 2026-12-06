import os
import time

import pytest
from pyspark.sql import SparkSession

# same time zone as the containers, so timestamps in the tests mean the same on any machine
os.environ['TZ'] = 'UTC'
time.tzset()


@pytest.fixture(scope='session')
def spark():
    """Local Spark session with Delta. The Delta jar is downloaded from Maven on the first run."""
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder
        .master('local[2]')
        .appName('airflow-delta-ignite-tests')
        .config('spark.sql.shuffle.partitions', '2')
        .config('spark.ui.enabled', 'false')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
