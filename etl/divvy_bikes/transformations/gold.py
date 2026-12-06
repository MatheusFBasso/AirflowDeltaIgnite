"""
Divvy gold: the current state, i.e. the latest snapshot of each silver table, one row per key.

The table is overwritten on every run. The MERGE used before kept the rows that left the feed: bike ids rotate after
every trip (GBFS), so gold.divvy_bikes_status kept growing with bikes that no longer exist.
"""
from datetime import timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import (array, avg, broadcast, col, cos, count, countDistinct, date_trunc, explode, floor,
                                   from_utc_timestamp, lit, max, min, min_by, radians, round, sqrt, when)

from common.paths import table_path
from common.utils import latest_rows, raise_if_empty, upsert, write_table

# DAG argument -> (table name in silver and gold, key)
TABLES = {
    'gold_bike_status': ('divvy_bikes_status', 'bike_id'),
    'gold_station_status': ('divvy_station_status', 'station_id'),
    'gold_station_information': ('divvy_station_information', 'station_id'),
    'gold_system_pricing_plan': ('divvy_system_pricing_plan', 'plan_id'),
    'gold_vehicle_types': ('divvy_vehicle_types', 'vehicle_type_id'),
}


def latest_snapshot(df: SparkDataFrame, key: str) -> SparkDataFrame:
    """Rows with the highest last_updated (the latest snapshot), one per key."""
    return latest_rows(df, 'last_updated').dropDuplicates([key])


def publish(spark: SparkSession, table: str, key: str) -> None:
    """Overwrites gold.<table> with the latest snapshot of silver.<table>."""
    df = latest_snapshot(spark.read.format('delta').load(table_path('silver', table)), key)
    raise_if_empty(df, f'silver.{table} is empty')
    write_table(df, table_path('gold', table), overwrite_schema=True)


# Vehicles of bike_status are attached to the closest station within this distance; farther ones get station_id null
STATION_RADIUS_M = 300
# Grid of 0.01 degree (about 1.1 x 0.8 km in Chicago): a station within 300 m is in the same or a neighbouring cell,
# so each vehicle is only compared with the stations of 9 cells
CELL = 0.01


def nearest_station(vehicles: SparkDataFrame, stations: SparkDataFrame) -> SparkDataFrame:
    """Adds station_id and distance_m of the closest station within STATION_RADIUS_M (null when there is none)."""
    neighbours = array(lit(-1), lit(0), lit(1))
    cells = (stations.select('station_id', col('lat').alias('s_lat'), col('lon').alias('s_lon'),
                             floor(col('lat') / CELL).alias('cy'), floor(col('lon') / CELL).alias('cx'))
                     .withColumn('dy', explode(neighbours)).withColumn('dx', explode(neighbours))
                     .select('station_id', 's_lat', 's_lon', (col('cy') + col('dy')).alias('cy'),
                             (col('cx') + col('dx')).alias('cx')))
    # flat-earth distance: exact enough over a few hundred metres
    distance = sqrt(((col('s_lat') - col('lat')) * 110_574) ** 2
                    + ((col('s_lon') - col('lon')) * 111_320 * cos(radians(col('lat')))) ** 2)
    return (vehicles.withColumn('cy', floor(col('lat') / CELL)).withColumn('cx', floor(col('lon') / CELL))
                    .join(broadcast(cells), ['cy', 'cx'], 'left')
                    .withColumn('distance_m', distance)
                    .groupBy(*vehicles.columns)
                    .agg(min_by('station_id', 'distance_m').alias('station_id'), min('distance_m').alias('distance_m'))
                    .withColumn('station_id', when(col('distance_m') <= STATION_RADIUS_M, col('station_id'))))


def hourly_availability(vehicles: SparkDataFrame) -> SparkDataFrame:
    """
    Average vehicles available per Chicago hour, station and vehicle type. A snapshot of the hour without vehicles at
    a station counts as zero, so the average divides by every snapshot of the hour.
    """
    vehicles = vehicles.withColumn('hour_chicago', date_trunc('hour', from_utc_timestamp('last_updated_ts',
                                                                                         'America/Chicago')))
    snapshots = vehicles.groupBy('hour_chicago').agg(countDistinct('last_updated').alias('snapshots'))
    return (vehicles.groupBy('hour_chicago', 'station_id', 'vehicle_type_id')
                    .agg(count('*').alias('vehicles'), avg('current_range_meters').alias('range_m'))
                    .join(snapshots, 'hour_chicago')
                    .select('hour_chicago', 'station_id', 'vehicle_type_id',
                            round(col('vehicles') / col('snapshots'), 2).alias('avg_vehicles'),
                            round('range_m').alias('avg_range_m'), 'snapshots'))


def publish_availability(spark: SparkSession) -> None:
    """Upserts the hours of silver.divvy_bikes_status from the last hour already in gold (it may have been partial)."""
    target = table_path('gold', 'divvy_vehicle_availability')
    vehicles = spark.read.format('delta').load(table_path('silver', 'divvy_bikes_status')).select(
        'last_updated', 'last_updated_ts', 'bike_id', 'vehicle_type_id', 'current_range_meters', 'lat', 'lon')
    if DeltaTable.isDeltaTable(spark, target):
        # the hour is in Chicago time; compare in UTC with a day of margin and let the hour filter below decide
        last = spark.read.format('delta').load(target).agg(max('hour_chicago')).first()[0]
        vehicles = vehicles.filter(col('last_updated_ts') >= lit(last - timedelta(days=1)))
    stations = latest_rows(spark.read.format('delta').load(table_path('silver', 'divvy_station_information')),
                           'last_updated').select('station_id', 'lat', 'lon')
    hourly = hourly_availability(nearest_station(vehicles, stations))
    if DeltaTable.isDeltaTable(spark, target):
        hourly = hourly.filter(col('hour_chicago') >= lit(last))
    upsert(spark, hourly, target, keys=['hour_chicago', 'station_id', 'vehicle_type_id'])
