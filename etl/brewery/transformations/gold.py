"""Brewery gold: breweries per country, in total and per brewery type, from the latest daily snapshot."""
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import col, lit

from common.utils import latest_rows, today


def brewery_type_total(daily: SparkDataFrame) -> SparkDataFrame:
    latest = latest_rows(daily, 'load_date')
    per_type = latest.groupBy('country').pivot('brewery_type').count().na.fill(0)
    return (latest.groupBy('country').count().withColumnRenamed('count', 'total')
                  .join(per_type, 'country', 'left')
                  .orderBy(col('total').desc())
                  .withColumn('load_date', lit(today()).cast('date')))
