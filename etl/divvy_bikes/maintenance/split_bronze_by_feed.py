"""
One-off migration: split bronze.divvy_bikes (the 5 feeds in one table) into one bronze table per feed.

Pause the two Divvy DAGs first, then run once inside the scheduler container:
    docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/divvy_bikes/maintenance/split_bronze_by_feed.py

Feeds whose new table already exists are skipped, so running it again does not duplicate rows.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json

from common.DeltaSpark import DeltaSpark
from common.paths import table_path
from common.utils import Now

FEEDS = ['bike_status', 'station_status', 'station_information', 'system_pricing_plan', 'vehicle_types']


def feed_rows(spark: SparkSession, source: SparkDataFrame, feed: str) -> SparkDataFrame:
    """
    Rows of one feed with the `data` struct reduced to the fields this feed has.

    The old table merged the schemas of all feeds, e.g. data.stations had the fields of station_status and of
    station_information. to_json drops the null fields, so reading the JSON back gives the schema of this feed only.
    """
    rows = source.filter(col('type') == feed).withColumn('data', to_json('data'))
    schema = spark.read.json(rows.select('data').rdd.map(lambda row: row.data)).schema
    return rows.withColumn('data', from_json('data', schema))


if __name__ == '__main__':
    log = Now()
    spark = DeltaSpark(app_name='Split bronze.divvy_bikes by feed').initialize()
    source_path = table_path('bronze', 'divvy_bikes')
    if not DeltaTable.isDeltaTable(spark, source_path):
        raise SystemExit(f'{source_path} is not a Delta table, nothing to migrate')
    source = spark.read.format('delta').load(source_path)

    for feed in FEEDS:
        target = table_path('bronze', f'divvy_{feed}')
        if DeltaTable.isDeltaTable(spark, target):
            log.log_message(f'{feed} | {target} already exists, skipped')
            continue
        rows = feed_rows(spark, source, feed)
        total = rows.count()
        if total == 0:
            log.log_message(f'{feed} | no rows in the old table, skipped')
            continue
        rows.write.format('delta').save(target)
        log.log_message(f'{feed} | {total} rows -> {target}')

    spark.stop()
