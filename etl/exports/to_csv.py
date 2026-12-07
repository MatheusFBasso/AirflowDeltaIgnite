"""
Exports Delta tables to CSV files to share: one file per table in data/exports, e.g. data/exports/gold.brewery.csv.

The selection is a comma-separated list of layers (all their tables) or layer.table names:

    docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/exports/to_csv.py gold
    docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/exports/to_csv.py \
        gold.divvy_station_status_now,silver.olist_orders_dataset --sep ";"

The driver writes each file itself (UTF-8 with BOM, so Excel shows accents), which keeps one file per table without
renaming Spark part files. That fits tables of a few million rows; for bigger ones df.write.csv (a folder of part
files) is the way. Exporting only reads the tables, so it can run while the pipelines write them.
"""
import argparse
import csv
import os

from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_json
from pyspark.sql.types import ArrayType, MapType, StructType

from common.DeltaSpark import DeltaSpark
from common.paths import BASE_PATH, WAREHOUSE_PATH
from common.utils import delta_tables, log

EXPORT_PATH = f'{BASE_PATH}/data/exports'


def resolve(spark: SparkSession, selection: str, warehouse: str = WAREHOUSE_PATH) -> list[str]:
    """'gold,silver.brewery' -> ['gold.<each gold table>', 'silver.brewery']. Fails on a name with no table."""
    tables = []
    for item in filter(None, (part.strip() for part in selection.split(','))):
        layer, _, table = item.partition('.')
        paths = delta_tables(spark, f'{warehouse}/{layer}.db/{table or "*"}')
        if not paths:
            raise ValueError(f'No Delta table matches {item!r}')
        tables += [f'{layer}.{path.rsplit("/", 1)[1]}' for path in paths]
    return tables


def flatten(df: SparkDataFrame) -> SparkDataFrame:
    """CSV has no nested types: arrays, structs and maps become JSON strings."""
    return df.select([to_json(field.name).alias(field.name)
                      if isinstance(field.dataType, (ArrayType, MapType, StructType)) else col(field.name)
                      for field in df.schema.fields])


def export(spark: SparkSession, table: str, sep: str = ',', warehouse: str = WAREHOUSE_PATH,
           export_path: str = EXPORT_PATH) -> str:
    """Writes <export_path>/<layer>.<table>.csv and returns its path."""
    layer, name = table.split('.', 1)
    df = flatten(spark.read.format('delta').load(f'{warehouse}/{layer}.db/{name}'))
    os.makedirs(export_path, exist_ok=True)
    target = f'{export_path}/{table}.csv'
    with open(f'{target}.tmp', 'w', newline='', encoding='utf-8-sig') as file:
        writer = csv.writer(file, delimiter=sep)
        writer.writerow(df.columns)
        writer.writerows(df.toLocalIterator())
    os.replace(f'{target}.tmp', target)  # readers never see a half-written file
    return target


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Export Delta tables to CSV')
    parser.add_argument('tables', help='comma-separated layers or layer.table, e.g. gold or gold.brewery')
    parser.add_argument('--sep', default=',', help='separator; ";" opens directly in Excel with a pt-BR locale')
    args = parser.parse_args()

    spark = DeltaSpark(app_name=f'Export CSV | {args.tables}').initialize()
    for table in resolve(spark, args.tables):
        log(f'EXPORT | {table} -> {export(spark, table, args.sep)}')
    spark.stop()
