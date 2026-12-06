from maintenance.vacuum import delta_tables


def test_delta_tables_lists_only_folders_with_a_delta_log(tmp_path):
    (tmp_path / 'silver.db' / 'orders' / '_delta_log').mkdir(parents=True)
    (tmp_path / 'bronze.db' / 'events' / '_delta_log').mkdir(parents=True)
    (tmp_path / 'bronze.db' / 'not_a_table').mkdir()
    (tmp_path / '_repair_backup' / 'old' / '_delta_log').mkdir(parents=True)

    assert delta_tables(str(tmp_path)) == [f'{tmp_path}/bronze.db/events', f'{tmp_path}/silver.db/orders']
