from divvy_bikes.transformations.gold import latest_snapshot


def test_latest_snapshot_drops_rows_that_left_the_feed(spark):
    # bike b was in the previous snapshot only (rented, or its id rotated): it must not be in gold
    df = spark.createDataFrame([('a', 1), ('b', 1), ('a', 2), ('a', 2)], ['bike_id', 'last_updated'])

    rows = latest_snapshot(df, 'bike_id').collect()

    assert [(row.bike_id, row.last_updated) for row in rows] == [('a', 2)]
