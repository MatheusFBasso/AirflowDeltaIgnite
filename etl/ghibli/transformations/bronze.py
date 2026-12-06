"""Ghibli bronze: appends the raw snapshots of one endpoint to bronze.ghibli_<endpoint>."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from common.paths import table_path
from common.utils import write_table
from ghibli.utils.paths import raw_bronze


def load_endpoint(spark: SparkSession, endpoint: str) -> None:
    df = (spark.read.option('multiLine', True).json(f'{raw_bronze}/{endpoint}/')
               .withColumn('last_updated_ts', col('last_updated').cast('timestamp'))
               .select('type', 'data', 'last_updated', 'ttl', 'version', 'last_updated_ts'))
    write_table(df, table_path('bronze', f'ghibli_{endpoint}'), mode='append', partition_by='type', merge_schema=True)
