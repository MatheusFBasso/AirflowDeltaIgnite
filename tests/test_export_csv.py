import csv
from datetime import datetime

import pytest

from exports.to_csv import export, resolve


def make_warehouse(tmp_path):
    for table in ['gold.db/brewery', 'gold.db/stations', 'silver.db/orders']:
        (tmp_path / table / '_delta_log').mkdir(parents=True)
    return str(tmp_path)


@pytest.mark.delta
def test_resolve_expands_layers_and_keeps_named_tables(spark, tmp_path):
    warehouse = make_warehouse(tmp_path)

    assert resolve(spark, 'gold, silver.orders', warehouse) == ['gold.brewery', 'gold.stations', 'silver.orders']


@pytest.mark.delta
def test_resolve_fails_on_a_table_that_does_not_exist(spark, tmp_path):
    with pytest.raises(ValueError, match='silver.nope'):
        resolve(spark, 'silver.nope', make_warehouse(tmp_path))


@pytest.mark.delta
def test_export_writes_one_csv_with_header_and_json_for_nested_columns(spark, tmp_path):
    warehouse, exports = tmp_path / 'warehouse', tmp_path / 'exports'
    df = spark.createDataFrame([('São Paulo', [1, 2], datetime(2026, 1, 2, 3, 4, 5))], 'city string, ids array<int>, ts timestamp')
    df.write.format('delta').save(str(warehouse / 'gold.db' / 'cities'))

    path = export(spark, 'gold.cities', sep=';', warehouse=str(warehouse), export_path=str(exports))

    with open(path, encoding='utf-8-sig', newline='') as file:
        assert list(csv.reader(file, delimiter=';')) == [['city', 'ids', 'ts'], ['São Paulo', '[1,2]', '2026-01-02 03:04:05']]
    assert [p.name for p in exports.iterdir()] == ['gold.cities.csv']
