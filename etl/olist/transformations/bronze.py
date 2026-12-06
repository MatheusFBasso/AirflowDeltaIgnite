"""Olist bronze: each CSV becomes bronze.<file name>, one partition per load day (a rerun replaces the day)."""
from glob import glob
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

from common.paths import table_path
from common.utils import log, today, write_table
from olist.utils.paths import raw_bronze


def load_csvs(spark: SparkSession, folder: str = raw_bronze) -> list[str]:
    day = today()
    tables = []
    for path in sorted(glob(f'{folder}*.csv')):
        # multiLine + escape: review comments have line breaks and quotes inside quoted fields
        df = (spark.read.option('header', 'true').option('multiLine', 'true').option('escape', '"').csv(path)
                   .withColumn('load_date', lit(day)))
        write_table(df, table_path('bronze', Path(path).stem), partition_by='load_date',
                    replace_where=f"load_date = '{day}'", merge_schema=True)
        tables.append(Path(path).stem)
    log(f'BRONZE | olist | {len(tables)} CSV files loaded from {folder}')
    return tables
