from common.paths import WAREHOUSE_PATH, table_path


def test_table_path_points_to_the_layer_database():
    assert table_path('silver', 'brewery') == f'{WAREHOUSE_PATH}/silver.db/brewery'
