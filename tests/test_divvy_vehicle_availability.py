from datetime import datetime

from divvy_bikes.transformations.gold import hourly_availability, nearest_station

STATIONS = [('A', 41.88000, -87.63000), ('B', 41.89990, -87.62000)]


def test_nearest_station_within_300_m_also_across_cells(spark):
    stations = spark.createDataFrame(STATIONS, 'station_id string, lat double, lon double')
    vehicles = spark.createDataFrame([
        ('v1', 41.88100, -87.63000),   # ~110 m north of A
        ('v2', 41.90010, -87.62000),   # ~22 m from B, but in the next 0.01 degree cell
        ('v3', 41.95000, -87.70000),   # kilometres from both
    ], 'bike_id string, lat double, lon double')

    rows = {r.bike_id: r for r in nearest_station(vehicles, stations).collect()}

    assert rows['v1'].station_id == 'A' and 100 < rows['v1'].distance_m < 120
    assert rows['v2'].station_id == 'B'
    assert rows['v3'].station_id is None


def test_hourly_availability_counts_snapshots_without_vehicles_as_zero(spark):
    # two snapshots in the 10:00 UTC hour (04:00 in Chicago): station A has 2 vehicles in the first, none in the second
    s1, s2 = datetime(2026, 1, 1, 10, 0), datetime(2026, 1, 1, 10, 20)
    vehicles = spark.createDataFrame([
        (1, s1, 'A', '2', 100.0), (1, s1, 'A', '2', 300.0), (1, s1, 'B', '2', 50.0),
        (2, s2, 'B', '2', 70.0),
    ], 'last_updated long, last_updated_ts timestamp, station_id string, vehicle_type_id string, '
       'current_range_meters double')

    rows = {r.station_id: r for r in hourly_availability(vehicles).collect()}

    assert rows['A'].hour_chicago == datetime(2026, 1, 1, 4, 0) and rows['A'].snapshots == 2
    assert (rows['A'].avg_vehicles, rows['A'].avg_range_m) == (1.0, 200.0)
    assert (rows['B'].avg_vehicles, rows['B'].avg_range_m) == (1.0, 60.0)
