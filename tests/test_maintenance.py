import pytest

from common.utils import delta_tables


@pytest.mark.delta
def test_delta_tables_lists_only_folders_with_a_delta_log(spark, tmp_path):
    (tmp_path / 'silver.db' / 'orders' / '_delta_log').mkdir(parents=True)
    (tmp_path / 'bronze.db' / 'events' / '_delta_log').mkdir(parents=True)
    (tmp_path / 'bronze.db' / 'not_a_table').mkdir()
    (tmp_path / '_repair_backup' / 'old' / '_delta_log').mkdir(parents=True)

    assert delta_tables(spark, f'{tmp_path}/*.db/*') == [f'file:{tmp_path}/bronze.db/events',
                                                         f'file:{tmp_path}/silver.db/orders']
