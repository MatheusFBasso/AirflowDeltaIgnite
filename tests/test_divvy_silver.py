from divvy_bikes.transformations.silver import FEEDS, snapshot_rows

BRONZE = 'last_updated long, last_updated_ts timestamp, data struct<stations: array<struct<station_id: string, ' \
         'num_bikes_available: string, last_reported: long>>>'


def test_snapshot_rows_explodes_only_the_latest_snapshot(spark):
    old = (1, None, ([('s1', '1', 1)],))
    new = (2, None, ([('s1', '3', 2), ('s2', '4', 2), ('s2', '4', 2)],))
    bronze = spark.createDataFrame([old, new], BRONZE).selectExpr('last_updated', 'CAST(last_updated AS TIMESTAMP) AS last_updated_ts', 'data')

    rows = snapshot_rows(bronze, 'stations', {'station_id': 'string', 'num_bikes_available': 'long',
                                              'last_reported': 'long'}, ['last_updated', 'last_reported'])

    assert rows.columns == ['station_id', 'num_bikes_available', 'last_reported', 'last_updated', 'last_updated_ts',
                            'last_reported_ts']
    assert sorted((r.station_id, r.num_bikes_available, r.last_updated) for r in rows.collect()) == [('s1', 3, 2), ('s2', 4, 2)]


def test_every_feed_keys_on_its_own_id_and_the_snapshot():
    assert {name: cfg['key'] for name, cfg in FEEDS.items()} == {
        'silver_bike_status': 'bike_id', 'silver_station_information': 'station_id',
        'silver_station_status': 'station_id', 'silver_system_pricing_plan': 'plan_id',
        'silver_vehicle_types': 'vehicle_type_id'}
    assert all(cfg['key'] in cfg['columns'] for cfg in FEEDS.values())
