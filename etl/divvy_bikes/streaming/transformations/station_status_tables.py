"""Tables of the Divvy station_status pipeline. Each run:
- bronze.divvy_station_status_events, streaming table: appends only the Kafka messages not read before
  (the offsets are kept in the pipeline storage);
- gold.divvy_station_status_now, materialized view: recomputed with the latest status of each station;
- gold.divvy_system_availability, materialized view: system totals at each feed snapshot of the last 7 days.
"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, unix_timestamp

from divvy_bikes.streaming import KAFKA_BOOTSTRAP, TOPIC
from divvy_bikes.streaming.station_status import latest_status, parse, system_availability

spark = SparkSession.active()


@dp.table(name='bronze.divvy_station_status_events')
def station_status_events():
    return parse(spark.readStream.format('kafka')
                 .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP)
                 .option('subscribe', TOPIC)
                 .option('startingOffsets', 'earliest')
                 .load())


@dp.materialized_view(name='gold.divvy_station_status_now')
def station_status_now():
    return latest_status(spark.read.table('bronze.divvy_station_status_events'))


@dp.materialized_view(name='gold.divvy_system_availability')
def system_availability_last_week():
    events = spark.read.table('bronze.divvy_station_status_events')
    return system_availability(events.where(col('last_updated') >= unix_timestamp() - 7 * 24 * 3600))
