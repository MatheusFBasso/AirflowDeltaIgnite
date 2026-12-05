import logging

import pytest
from pyspark.sql.functions import explode

from common.utils import Now, append_new, delta_upsert, raise_if_empty, safe_save_to_delta


def test_log_message_goes_to_the_logger(caplog):
    with caplog.at_level(logging.INFO, logger='airflow_delta_ignite'):
        Now().log_message('LOADING TABLE')
    assert 'LOADING TABLE' in caplog.text


def test_raise_if_empty_sees_rows_when_a_nested_field_is_missing_in_the_file(spark, tmp_path):
    # bronze.divvy_bikes case: the table schema has fields from another feed that this file does not have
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
def test_delta_upsert_accepts_duplicated_keys_in_the_source(spark, tmp_path):
    path = str(tmp_path / 'films')
    spark.createDataFrame([('f1', 'old')], ['id', 'title']).write.format('delta').save(path)

    source = spark.createDataFrame([('f1', 'new'), ('f1', 'new'), ('f2', 'other')], ['id', 'title'])
    delta_upsert(spark_session=spark, match_keys='id', df=source, delta_path=path)

    rows = {r.id: r.title for r in spark.read.format('delta').load(path).collect()}
    assert rows == {'f1': 'new', 'f2': 'other'}


@pytest.mark.delta
def test_safe_save_replace_where_keeps_the_other_partitions(spark, tmp_path):
    def save(day, rows):
        df = spark.createDataFrame([(day, r) for r in rows], ['dat_ref_carga', 'value'])
        safe_save_to_delta(df=df, delta_layer='bronze', table_name='orders', mode='overwrite',
                           partition_by='dat_ref_carga', spark_path=str(tmp_path), log=False,
                           replace_where=f"dat_ref_carga = '{day}'")

    save('2026-01-01', [1, 2])
    save('2026-01-02', [3])
    save('2026-01-02', [3])  # rerun of the same day

    df = spark.read.format('delta').load(str(tmp_path / 'data/warehouse/bronze.db/orders'))
    assert {(r.dat_ref_carga, r.value) for r in df.collect()} == {('2026-01-01', 1), ('2026-01-01', 2), ('2026-01-02', 3)}
    assert df.count() == 3
