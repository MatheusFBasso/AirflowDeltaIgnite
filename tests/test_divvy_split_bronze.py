from divvy_bikes.maintenance.split_bronze_by_feed import feed_rows

# old bronze.divvy_bikes: one `data` struct with the fields of every feed
SCHEMA = ('type string, last_updated long, data struct<stations: array<struct<'
          'station_id: string, num_bikes_available: long, name: string, capacity: long>>>')


def test_feed_rows_keeps_only_the_fields_of_the_feed(spark):
    source = spark.createDataFrame([
        ('station_status', 1, ([('s1', 3, None, None), ('s2', 0, None, None)],)),
        ('station_information', 1, ([('s1', None, 'Main St', 15)],)),
    ], SCHEMA)

    status = feed_rows(spark, source, 'station_status')
    fields = status.schema['data'].dataType['stations'].dataType.elementType.fieldNames()

    assert sorted(fields) == ['num_bikes_available', 'station_id']
    assert status.count() == 1
    assert [s.station_id for s in status.first().data.stations] == ['s1', 's2']
