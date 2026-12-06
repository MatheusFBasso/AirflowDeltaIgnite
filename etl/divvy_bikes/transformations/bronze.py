"""Divvy bronze: appends the raw snapshots of one feed to bronze.divvy_<feed>."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

from common.paths import table_path
from common.utils import log
from divvy_bikes.utils.paths import raw_bronze


def load_feed(spark: SparkSession, feed: str) -> None:
    (spark.read.json(f'{raw_bronze}/{feed}/')
          .withColumn('type', lit(feed))
          .withColumn('last_updated_ts', col('last_updated').cast('timestamp'))
          .select('type', 'data', 'last_updated', 'ttl', 'version', 'last_updated_ts')
          .write.format('delta').mode('append').option('mergeSchema', 'true')
          .save(table_path('bronze', f'divvy_{feed}')))
    log(f'BRONZE | divvy_{feed} | raw snapshots appended')
