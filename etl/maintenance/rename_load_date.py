"""
One-off migration: the load-date columns get English names.

    dat_ref_carga / date_ref_carga -> load_date   (Olist bronze, Brewery silver and gold, Olist gold)
    date_ref_carga in Ghibli silver -> dropped    (it was a copy of last_updated_ts, used as partition column)

Each table is rewritten once with the new name and partitioning (all of them are small). Pause the Olist, Brewery and
Ghibli DAGs, then run once in the scheduler container:

    docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/maintenance/rename_load_date.py

Tables without the old columns are skipped, so running it again changes nothing.
"""
from pyspark.sql import SparkSession

from common.DeltaSpark import DeltaSpark
from common.utils import log
from maintenance.vacuum import delta_tables

RENAMES = {'dat_ref_carga': 'load_date', 'date_ref_carga': 'load_date'}


def migrate(spark: SparkSession, path: str) -> bool:
    """Rewrites the table with the new column names; returns False when there is nothing to change."""
    df = spark.read.format('delta').load(path)
    old = [c for c in df.columns if c in RENAMES]
    if not old:
        return False
    partitions = spark.sql(f'DESCRIBE DETAIL delta.`{path}`').first().partitionColumns
    if '/silver.db/ghibli_' in path:
        df, partitions = df.drop(*old), []
    else:
        df = df.withColumnsRenamed({c: RENAMES[c] for c in old})
        partitions = [RENAMES.get(c, c) for c in partitions]
    df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').partitionBy(*partitions).save(path)
    return True


if __name__ == '__main__':
    spark = DeltaSpark(app_name='Migration | load_date').initialize()
    for path in delta_tables():
        if migrate(spark, path):
            log(f'MIGRATED | {path}')
    spark.stop()
