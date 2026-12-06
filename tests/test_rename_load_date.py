import pytest

from maintenance.rename_load_date import migrate


@pytest.mark.delta
def test_migrate_renames_the_partition_column_and_drops_the_ghibli_copy(spark, tmp_path):
    olist, ghibli = str(tmp_path / 'bronze.db' / 'olist_orders'), str(tmp_path / 'silver.db' / 'ghibli_films')
    spark.createDataFrame([('o1', '2026-01-01')], 'id string, dat_ref_carga string') \
        .write.format('delta').partitionBy('dat_ref_carga').save(olist)
    spark.createDataFrame([('f1', '2026-01-01')], 'id string, date_ref_carga string') \
        .write.format('delta').partitionBy('date_ref_carga').save(ghibli)

    assert migrate(spark, olist) and migrate(spark, ghibli)
    assert not migrate(spark, olist)  # already migrated

    detail = lambda path: spark.sql(f'DESCRIBE DETAIL delta.`{path}`').first()  # noqa: E731
    assert spark.read.format('delta').load(olist).columns == ['id', 'load_date']
    assert detail(olist).partitionColumns == ['load_date']
    assert spark.read.format('delta').load(ghibli).columns == ['id'] and detail(ghibli).partitionColumns == []
