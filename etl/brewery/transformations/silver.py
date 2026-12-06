"""
Brewery silver: brewery_daily keeps one snapshot per day (a rerun replaces the day) and brewery is the current table,
where a MERGE rewrites only the rows that changed.
"""
from delta.tables import DeltaTable
from pyspark.sql import Column
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import abs, coalesce, col, concat, initcap, lit, lower, regexp_replace, trim, when
from pyspark.sql.types import StringType, StructField, StructType

from brewery.utils.paths import raw_bronze
from common.paths import table_path
from common.utils import raise_if_empty, today, write_table

RAW_SCHEMA = StructType([StructField(name, StringType(), name != 'id') for name in [
    'id', 'name', 'brewery_type', 'address_1', 'address_2', 'address_3', 'city', 'state_province', 'postal_code',
    'country', 'longitude', 'latitude', 'phone', 'website_url', 'state', 'street']])


def tidy(name: str) -> Column:
    """Capitalized words with single spaces."""
    return regexp_replace(trim(initcap(col(name))), ' +', ' ')


def coordinate(name: str, limit: int) -> Column:
    """Decimal comma becomes a point; a value out of range becomes 0.0."""
    value = regexp_replace(name, ',', '.').cast('double')
    return when(abs(value) > limit, 0.0).otherwise(value)


def transform(df: SparkDataFrame) -> SparkDataFrame:
    """Fails on a duplicated id, joins the address lines and cleans the text and coordinate columns."""
    if df.groupBy('id').count().filter(col('count') > 1).count():
        raise ValueError('ID IS DUPLICATED')
    address = concat(when(col('address_1').isNull(), '').otherwise(concat(col('address_1'), lit(' | '))),
                     coalesce(col('address_2'), lit('')),
                     when(col('address_3').isNull(), '').otherwise(concat(lit(' | '), col('address_3'))))
    return (df.withColumn('address', address)
              .withColumns({'brewery_type': lower(trim(col('brewery_type'))),
                            **{name: tidy(name) for name in ['name', 'city', 'country', 'state', 'street']},
                            'latitude': coordinate('latitude', 90), 'longitude': coordinate('longitude', 180)})
              # state_province repeats state
              .drop('address_1', 'address_2', 'address_3', 'state_province'))


def run(spark: SparkSession) -> None:
    df = transform(spark.read.schema(RAW_SCHEMA).json(raw_bronze, multiLine=True))
    raise_if_empty(df, f'No breweries in {raw_bronze}')
    day = today()
    df = df.withColumn('load_date', lit(day).cast('date'))

    write_table(df, table_path('silver', 'brewery_daily'), partition_by='load_date',
                replace_where=f"load_date = '{day}'")

    current = table_path('silver', 'brewery')
    if not DeltaTable.isDeltaTable(spark, current):
        write_table(df, current, partition_by='load_date')
        return
    # only rows that changed are rewritten; unchanged rows keep their load_date
    columns = [c for c in df.columns if c != 'id']
    changed = ' OR '.join(f'NOT (as_is.{c} <=> as_now.{c})' for c in columns if c != 'load_date')
    (DeltaTable.forPath(spark, current).alias('as_is')
        .merge(df.alias('as_now'), 'as_is.id = as_now.id')
        .whenMatchedUpdate(condition=changed, set={c: f'as_now.{c}' for c in columns})
        .whenNotMatchedInsertAll()
        .execute())
