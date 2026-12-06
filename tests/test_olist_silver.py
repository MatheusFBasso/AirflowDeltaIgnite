import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from olist.transformations.silver import apply_schema

SCHEMA = StructType([StructField('id', StringType(), False), StructField('qty', IntegerType())])


def test_apply_schema_selects_and_casts_the_schema_columns(spark):
    df = spark.createDataFrame([('a', '1', 'x')], 'id string, qty string, extra string')

    out = apply_schema(df, SCHEMA)

    assert out.dtypes == [('id', 'string'), ('qty', 'int')]
    assert out.first().qty == 1


def test_apply_schema_fails_on_nulls_in_a_required_column(spark):
    df = spark.createDataFrame([(None, '1')], 'id string, qty string')

    with pytest.raises(ValueError, match='required'):
        apply_schema(df, SCHEMA)


def test_apply_schema_fails_on_a_value_that_does_not_fit_the_type(spark):
    # ANSI mode (Spark 4 default): the cast fails instead of returning null
    df = spark.createDataFrame([('a', 'not a number')], 'id string, qty string')

    with pytest.raises(Exception):
        apply_schema(df, SCHEMA).collect()
