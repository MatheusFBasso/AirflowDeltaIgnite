"""
Divvy silver: one row per bike, station, plan or vehicle type of the latest bronze snapshot, with typed columns.
append_new skips the rows already loaded, so a rerun adds nothing.

Bike status keeps only 30 days: bike ids change after every trip (GBFS), so old rows cannot be followed over time.
Its long-term history is gold.divvy_vehicle_availability (vehicles per hour and station).
"""
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_date, date_sub, explode

from common.paths import table_path
from common.utils import append_new, latest_rows, raise_if_empty

# DAG argument -> bronze feed, list inside `data`, silver table, key, typed columns and the columns that get a _ts copy
FEEDS = {
    'silver_bike_status': dict(
        feed='bike_status', array='bikes', table='divvy_bikes_status', key='bike_id', timestamps=['last_updated'],
        retention_days=30,
        columns={'bike_id': 'string', 'vehicle_type_id': 'string', 'lat': 'double', 'lon': 'double',
                 'current_range_meters': 'double', 'rental_uris': 'string', 'is_reserved': 'boolean',
                 'is_disabled': 'boolean'}),
    'silver_station_information': dict(
        feed='station_information', array='stations', table='divvy_station_information', key='station_id',
        timestamps=['last_updated'],
        columns={'station_id': 'string', 'name': 'string', 'short_name': 'string', 'lat': 'double', 'lon': 'double',
                 'rental_uris': 'string'}),
    'silver_station_status': dict(
        feed='station_status', array='stations', table='divvy_station_status', key='station_id',
        timestamps=['last_updated', 'last_reported'],
        columns={'num_bikes_disabled': 'long', 'num_docks_disabled': 'long', 'is_returning': 'long',
                 'is_renting': 'long', 'vehicle_types_available': 'string', 'num_ebikes_available': 'long',
                 'is_installed': 'long', 'last_reported': 'long', 'num_scooters_unavailable': 'long',
                 'num_docks_available': 'long', 'num_bikes_available': 'long', 'station_id': 'string',
                 'num_scooters_available': 'long'}),
    'silver_system_pricing_plan': dict(
        feed='system_pricing_plan', array='plans', table='divvy_system_pricing_plan', key='plan_id', timestamps=[],
        columns={'currency': 'string', 'description': 'string', 'name': 'string', 'price': 'double',
                 'plan_id': 'string', 'is_taxable': 'boolean', 'per_min_pricing': 'string'}),
    'silver_vehicle_types': dict(
        feed='vehicle_types', array='vehicle_types', table='divvy_vehicle_types', key='vehicle_type_id',
        timestamps=[], columns={'form_factor': 'string', 'propulsion_type': 'string', 'vehicle_type_id': 'string'}),
}


def snapshot_rows(bronze: SparkDataFrame, array: str, columns: dict, timestamps: list) -> SparkDataFrame:
    """The items of the latest snapshot, one row each, with `columns` cast to their types."""
    rows = (latest_rows(bronze, 'last_updated_ts')
            .select(explode(f'data.{array}').alias('item'), 'last_updated').distinct()
            .select(*[col(f'item.{name}').cast(kind).alias(name) for name, kind in columns.items()],
                    col('last_updated').cast('long').alias('last_updated')))
    for name in timestamps:
        rows = rows.withColumn(f'{name}_ts', col(name).cast('timestamp'))
    return rows


def run(spark: SparkSession, name: str) -> None:
    cfg = FEEDS[name]
    bronze = spark.read.format('delta').load(table_path('bronze', f"divvy_{cfg['feed']}"))
    rows = snapshot_rows(bronze, cfg['array'], cfg['columns'], cfg['timestamps'])
    raise_if_empty(rows, f"bronze.divvy_{cfg['feed']}: no {cfg['array']} in the latest snapshot")
    append_new(spark, rows, table_path('silver', cfg['table']), keys=[cfg['key'], 'last_updated'])
    if cfg.get('retention_days'):
        DeltaTable.forPath(spark, table_path('silver', cfg['table'])).delete(
            col('last_updated_ts') < date_sub(current_date(), cfg['retention_days']))
