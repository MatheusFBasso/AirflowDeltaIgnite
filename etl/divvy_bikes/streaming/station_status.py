"""Transformations of the Divvy station_status stream, used by the Declarative Pipeline of this folder."""
from pyspark.sql import DataFrame
from pyspark.sql.functions import (col, count, count_if, from_json, from_utc_timestamp, max as max_, max_by, struct,
                                   sum as sum_)

# one station of the GBFS station_status feed, plus the feed's last_updated added by the producer
STATUS_FIELDS = {
    'station_id': 'string', 'num_bikes_available': 'long', 'num_ebikes_available': 'long',
    'num_bikes_disabled': 'long', 'num_scooters_available': 'long', 'num_scooters_unavailable': 'long',
    'num_docks_available': 'long', 'num_docks_disabled': 'long', 'vehicle_types_available': 'string',
    'is_installed': 'long', 'is_renting': 'long', 'is_returning': 'long', 'last_reported': 'long',
    'last_updated': 'long',
}
KAFKA_FIELDS = ['kafka_timestamp', 'partition', 'offset']


def parse(messages: DataFrame) -> DataFrame:
    """Kafka records -> one row per message: the station fields plus the Kafka timestamp, partition and offset."""
    schema = ', '.join(f'{name} {kind}' for name, kind in STATUS_FIELDS.items())
    return (messages
            .select(from_json(col('value').cast('string'), schema).alias('status'),
                    col('timestamp').alias('kafka_timestamp'), 'partition', 'offset')
            .select('status.*', *KAFKA_FIELDS))


def latest_status(events: DataFrame) -> DataFrame:
    """The newest message of each station (highest feed last_updated), with the epoch seconds also as timestamps.

    Written for Declarative Pipelines (Spark 4.2.1): events.columns is not allowed in a pipeline query, and with
    struct('*'), withColumn or dropDuplicates the pipeline missed that this view reads the events table, so it ran
    before the new events were written and stayed one run behind. Fields listed by name and one select avoid both."""
    fields = [name for name in [*STATUS_FIELDS, *KAFKA_FIELDS] if name != 'station_id']
    return (events.groupBy('station_id').agg(max_by(struct(*fields), 'last_updated').alias('latest'))
            .select('station_id', 'latest.*',
                    *[col(f'latest.{name}').cast('timestamp').alias(f'{name}_ts')
                      for name in ('last_reported', 'last_updated')]))


def system_availability(events: DataFrame) -> DataFrame:
    """Totals of the stations in service at each feed snapshot: bikes, e-bikes and free docks, and how many stations
    were empty (no bike) or full (no free dock). A snapshot sent twice by the producer counts once: grouped by station
    and snapshot first (dropDuplicates, like withColumn, hides the source table from the pipeline)."""
    counts = ['num_bikes_available', 'num_ebikes_available', 'num_docks_available']
    stations = (events.where(col('is_installed') == 1).groupBy('station_id', 'last_updated')
                .agg(*[max_(name).alias(name) for name in counts]))
    return (stations.groupBy('last_updated')
            .agg(count('*').alias('stations'),
                 sum_('num_bikes_available').alias('bikes_available'),
                 sum_('num_ebikes_available').alias('ebikes_available'),
                 sum_('num_docks_available').alias('docks_available'),
                 count_if(col('num_bikes_available') == 0).alias('empty_stations'),
                 count_if(col('num_docks_available') == 0).alias('full_stations'))
            .select(from_utc_timestamp(col('last_updated').cast('timestamp'), 'America/Chicago').alias('time_chicago'),
                    'last_updated', 'stations', 'bikes_available', 'ebikes_available', 'docks_available',
                    'empty_stations', 'full_stations'))
