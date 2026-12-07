# Divvy Bikes Pipeline

Ingests the [Divvy](https://divvybikes.com/system-data) bike share feeds of Chicago (GBFS 2.3) and keeps a history of
snapshots in silver, the current state of each bike, station and plan in gold, and the hourly vehicles available near
each station.

- **DAGs**: `dags/divvy_bikes/DivvyBikesDagStatus.py` (every 20 min: `bike_status`),
  `dags/divvy_bikes/DivvyBikesInfoPricing.py` (daily 09:00: `station_information`, `system_pricing_plan`, `vehicle_types`)
  and `dags/divvy_bikes/DivvyStationStatusStream.py` (every 5 min: the station status stream, see below).
- **Code**: `etl/divvy_bikes/`
- **Tables**: `s3a://lakehouse/warehouse/<layer>.db/<table>`, in the SeaweedFS bucket (see `etl/common/paths.py`)

## Flow

Each feed runs `pre_clean >> extract >> bronze >> silver >> gold >> post_clean`.

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/divvy_bikes.py` | `data/raw_data/divvy_bikes/<feed>/extracted_at_<ts>.json` | one JSON file per run |
| Bronze | `transformations/bronze.py` | `bronze.divvy_<feed>`, one table per feed | append, schema can evolve |
| Silver | `transformations/silver.py` | `silver.divvy_bikes_status`, `divvy_station_information`, `divvy_system_pricing_plan`, `divvy_vehicle_types` | insert only new `(id, last_updated)`; bike status keeps 30 days |
| Gold | `transformations/gold.py` | `gold.<same names>` | overwrite with the latest snapshot: one row per bike/station/plan |
| Gold | `transformations/gold.py` | `gold.divvy_vehicle_availability` (bike status only) | MERGE of the hours since the last run |

`pre_clean` moves files from the previous run to `bkp/` and `post_clean` deletes backups older than `n_days`.

Each feed has its own bronze table, so no Delta table has two writers at the same time. Delta on a local disk only
guarantees concurrent writes inside a single Spark driver, and each Airflow task is a separate `spark-submit`.
It also keeps the schemas apart: `station_status` and `station_information` both have a `data.stations` list with
different fields. The old shared table `bronze.divvy_bikes` was split with
`etl/divvy_bikes/maintenance/split_bronze_by_feed.py`.

## Details

- Silver reads only the latest snapshot (`max(last_updated_ts)`) from bronze, explodes the list in `data` and casts
  every column. An empty snapshot raises `ValueError('No Data')`.
- Silver is idempotent: re-running a task with the same snapshot does not duplicate rows.

```python
# etl/divvy_bikes/transformations/silver.py
append_new(spark, rows, table_path('silver', cfg['table']), keys=[cfg['key'], 'last_updated'])
```

- Each feed is one entry of `FEEDS` (list inside `data`, key, typed columns), and `snapshot_rows` does the work for
  all of them.

- Gold is the current state: it is overwritten with the latest snapshot in silver, one row per key. A MERGE would
  keep the bikes that left the feed (GBFS rotates bike ids after every trip):

```python
# etl/divvy_bikes/transformations/gold.py
def latest_snapshot(df: SparkDataFrame, key: str) -> SparkDataFrame:
    return latest_rows(df, 'last_updated').dropDuplicates([key])
```

### Bike status: vehicles per station and hour

`bike_status` lists the e-bikes and e-scooters that are not in a rental. Their ids change after every trip (GBFS
privacy rule), so a vehicle cannot be followed over time: across 6 snapshots, 10,951 ids appeared and none was in all
of them. The useful history is per area, so:

- Silver keeps every vehicle for 30 days (deleted by the silver task itself, so the table keeps one writer).
- `gold.divvy_bikes_status` is the latest snapshot, for a map of the vehicles available now.
- `gold.divvy_vehicle_availability` has one row per Chicago hour, station and vehicle type: `avg_vehicles` (a
  snapshot without vehicles at the station counts as zero), `avg_range_m` and `snapshots`. A vehicle belongs to the
  closest station within 300 m (`station_id` null when there is none). Stations are compared only within a 0.01
  degree grid cell and its neighbours, so the distance check stays small. Each run recomputes the last hour already
  in gold, which may have been partial, and adds the new ones.\r\n
## Streaming station status

`station_status` runs as a stream. `divvy-producer` publishes the feed to Kafka every minute and the
`DivvyStationStatusStream` DAG runs the pipeline every 5 minutes (`pipeline_task` in `common/airflow_tasks.py`).
The batch tables `bronze`/`silver`/`gold.divvy_station_status` stopped being updated on 2026-12-06 and are kept as
history.

| Step | Code | Output |
|---|---|---|
| Producer | `streaming/producer.py` (`divvy-producer` container) | Kafka topic `divvy.station_status`: one message per station, key `station_id`, value the station JSON plus the feed's `last_updated`; a snapshot already sent is skipped |
| Bronze | `streaming/transformations/station_status_tables.py` | `bronze.divvy_station_status_events`: streaming table, each run appends only the offsets not read before, with the Kafka timestamp, partition and offset |
| Gold | same file | `gold.divvy_station_status_now`: materialized view, the newest message of each station, also stations that left the feed |
| Gold | same file | `gold.divvy_system_availability`: materialized view, totals of the stations in service at each snapshot of the last 7 days (bikes, e-bikes, free docks, empty and full stations, `time_chicago`) |

The pipeline is a Spark Declarative Pipeline (`streaming/spark-pipeline.yml`). It runs on the Spark Connect server,
whose catalog is the Hive metastore in Postgres, and keeps the Kafka offsets in
`s3a://lakehouse/pipelines/divvy_station_status`. The transformations are plain functions in `streaming/station_status.py`,
tested in `tests/test_divvy_streaming.py`. They avoid `withColumn`, `struct('*')` and `dropDuplicates`, which hid the
source table from the pipeline (see incident 8 in the README).

The Superset dashboard "Divvy Bikes: stations now" (`superset/dashboards/divvy/`) maps the stations by availability
and charts the last 24 hours from these gold tables.
