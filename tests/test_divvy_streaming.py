import json
from datetime import datetime

from divvy_bikes.streaming.producer import messages
from divvy_bikes.streaming.station_status import latest_status, parse, system_availability

FEED = {'last_updated': 1765000000, 'ttl': 60, 'data': {'stations': [
    {'station_id': 'a', 'num_bikes_available': 3, 'last_reported': 1764999990,
     'vehicle_types_available': [{'vehicle_type_id': '1', 'count': 3}]},
    {'station_id': 'b', 'num_bikes_available': 0, 'last_reported': 1764999900},
]}}
NEWER = {'last_updated': 1765000060, 'ttl': 60, 'data': {'stations': [
    {'station_id': 'a', 'num_bikes_available': 5, 'last_reported': 1765000050},
]}}


def kafka_records(spark, feeds):
    """What the Kafka source returns for the messages of these feeds (value, timestamp, partition, offset)."""
    values = [value for feed in feeds for _, value in messages(feed)]
    rows = [(bytearray(value.encode()), datetime(2026, 12, 6, 12, 0, n), 0, n) for n, value in enumerate(values)]
    return spark.createDataFrame(rows, 'value binary, timestamp timestamp, partition int, offset long')


def test_messages_one_per_station_with_the_feed_time():
    out = list(messages(FEED))
    assert [key for key, _ in out] == ['a', 'b']
    assert json.loads(out[0][1])['last_updated'] == 1765000000


def test_parse_keeps_the_fields_and_the_kafka_position(spark):
    events = {row.station_id: row for row in parse(kafka_records(spark, [FEED])).collect()}
    assert events['a'].num_bikes_available == 3 and events['a'].last_updated == 1765000000
    assert events['b'].offset == 1 and events['b'].num_ebikes_available is None
    assert json.loads(events['a'].vehicle_types_available) == [{'vehicle_type_id': '1', 'count': 3}]


def test_latest_status_is_the_newest_message_of_each_station(spark):
    now = {row.station_id: row for row in latest_status(parse(kafka_records(spark, [NEWER, FEED]))).collect()}
    assert now['a'].num_bikes_available == 5 and now['b'].num_bikes_available == 0
    assert now['a'].last_updated_ts == datetime(2025, 12, 6, 5, 47, 40)
    assert now['b'].last_reported_ts == datetime(2025, 12, 6, 5, 45)


def test_system_availability_totals_each_snapshot_once(spark):
    out_of_service = {'station_id': 'c', 'num_bikes_available': 9, 'num_docks_available': 0, 'is_installed': 0,
                      'last_reported': 1764999900}
    feed = {**FEED, 'data': {'stations': [
        {**FEED['data']['stations'][0], 'num_ebikes_available': 1, 'num_docks_available': 7, 'is_installed': 1},
        {**FEED['data']['stations'][1], 'num_ebikes_available': 0, 'num_docks_available': 0, 'is_installed': 1},
        out_of_service]}}
    newer = {**NEWER, 'data': {'stations': [{**NEWER['data']['stations'][0], 'is_installed': 1}]}}
    rows = system_availability(parse(kafka_records(spark, [feed, feed, newer]))).orderBy('last_updated').collect()
    assert [(r.last_updated, r.stations, r.bikes_available) for r in rows] == [(1765000000, 2, 3), (1765000060, 1, 5)]
    first = rows[0]
    assert (first.ebikes_available, first.docks_available, first.empty_stations, first.full_stations) == (1, 7, 1, 1)
    assert first.time_chicago == datetime(2025, 12, 5, 23, 46, 40)
