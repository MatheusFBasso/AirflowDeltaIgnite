"""Ghibli silver: one row per entity of the latest bronze snapshot, upserted by id."""
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, explode

from common.paths import table_path
from common.utils import latest_rows, raise_if_empty, upsert

FIELDS = {
    'films': ['id', 'title', 'original_title', 'original_title_romanised', 'image', 'movie_banner', 'description',
              'director', 'producer', 'release_date', 'running_time', 'rt_score', 'people', 'species', 'locations',
              'vehicles', 'url'],
    'locations': ['id', 'name', 'climate', 'terrain', 'surface_water', 'residents', 'films', 'url'],
    'people': ['id', 'name', 'gender', 'age', 'eye_color', 'hair_color', 'films', 'species', 'url'],
    'species': ['id', 'name', 'classification', 'eye_colors', 'hair_colors', 'people', 'films', 'url'],
    'vehicles': ['id', 'name', 'description', 'vehicle_class', 'length', 'pilot', 'films', 'url'],
}


def entities(bronze: SparkDataFrame, fields: list) -> SparkDataFrame:
    """The entities of the latest snapshot with an id, one row each, plus the snapshot times and processed_at."""
    return (latest_rows(bronze, 'last_updated_ts')
            .select('last_updated', 'last_updated_ts', explode('data').alias('item'))
            .select('last_updated', 'last_updated_ts', *[col(f'item.{field}').alias(field) for field in fields])
            .filter(col('id').isNotNull()).distinct()
            .withColumn('processed_at', current_timestamp()))


def run(spark: SparkSession, endpoint: str) -> None:
    df = entities(spark.read.format('delta').load(table_path('bronze', f'ghibli_{endpoint}')), FIELDS[endpoint])
    raise_if_empty(df, f'bronze.ghibli_{endpoint}: no {endpoint} in the latest snapshot')
    upsert(spark, df, table_path('silver', f'ghibli_{endpoint}'), keys=['id'])
