import logging

import pytest
from pyspark.sql.functions import explode

from common.utils import append_new, latest_rows, log, raise_if_empty, upsert, write_table


def test_log_goes_to_the_project_logger(caplog):
    with caplog.at_level(logging.INFO, logger='airflow_delta_ignite'):
        log('LOADING TABLE')
    assert 'LOADING TABLE' in caplog.text


def test_latest_rows_keeps_every_row_of_the_highest_value(spark):
    df = spark.createDataFrame([('a', 1), ('b', 2), ('c', 2)], ['id', 'snapshot'])
    assert sorted(r.id for r in latest_rows(df, 'snapshot').collect()) == ['b', 'c']


def test_raise_if_empty_sees_rows_when_a_nested_field_is_missing_in_the_file(spark, tmp_path):
    # the table schema has a nested field that this file does not have
    path = str(tmp_path / 'raw')
    spark.createDataFrame([(1, [(10,), (11,)])], 'last_updated long, stations array<struct<num_bikes: long>>') \
        .write.parquet(path)
    table_schema = 'last_updated long, stations array<struct<num_bikes: long, is_charging: boolean>>'
    df = spark.read.schema(table_schema).parquet(path) \
        .select(explode('stations').alias('station'), 'last_updated').distinct()

    raise_if_empty(df)

    with pytest.raises(ValueError, match='No Data'):
        raise_if_empty(df.filter('last_updated = 2'))


@pytest.mark.delta
def test_append_new_does_not_duplicate_on_rerun(spark, tmp_path):
    path = str(tmp_path / 'status')
    df = spark.createDataFrame([('b1', 100, 1.0), ('b2', 100, 2.0)], ['bike_id', 'last_updated', 'lat'])

    append_new(spark, df, path, keys=['bike_id', 'last_updated'])
    append_new(spark, df, path, keys=['bike_id', 'last_updated'])
    assert spark.read.format('delta').load(path).count() == 2

    next_snapshot = spark.createDataFrame([('b1', 200, 1.5)], ['bike_id', 'last_updated', 'lat'])
    append_new(spark, next_snapshot, path, keys=['bike_id', 'last_updated'])
    assert spark.read.format('delta').load(path).count() == 3


@pytest.mark.delta
def test_upsert_creates_the_table_and_accepts_duplicated_keys_in_the_source(spark, tmp_path):
    path = str(tmp_path / 'films')
    upsert(spark, spark.createDataFrame([('f1', 'old')], ['id', 'title']), path, keys=['id'])

    source = spark.createDataFrame([('f1', 'new'), ('f1', 'new'), ('f2', 'other')], ['id', 'title'])
    upsert(spark, source, path, keys=['id'])

    rows = {r.id: r.title for r in spark.read.format('delta').load(path).collect()}
    assert rows == {'f1': 'new', 'f2': 'other'}


@pytest.mark.delta
def test_write_table_replace_where_keeps_the_other_partitions(spark, tmp_path):
    path = str(tmp_path / 'orders')

    def save(day, rows):
        df = spark.createDataFrame([(day, r) for r in rows], ['load_date', 'value'])
        write_table(df, path, partition_by='load_date', replace_where=f"load_date = '{day}'")

    save('2026-01-01', [1, 2])
    save('2026-01-02', [3])
    save('2026-01-02', [3])  # rerun of the same day

    df = spark.read.format('delta').load(path)
    assert {(r.load_date, r.value) for r in df.collect()} == {('2026-01-01', 1), ('2026-01-01', 2), ('2026-01-02', 3)}
    assert df.count() == 3
