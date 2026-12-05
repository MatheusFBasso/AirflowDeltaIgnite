# Divvy Bikes Pipeline

Ingests the [Divvy](https://divvybikes.com/system-data) bike share feeds of Chicago (GBFS 2.3) and keeps a history of
snapshots in silver and the current state of each bike, station and plan in gold.

- **DAGs**: `dags/divvy_bikes/DivvyBikesDagStatus.py` (every 20 min: `bike_status`, `station_status`) and
  `dags/divvy_bikes/DivvyBikesInfoPricing.py` (daily 09:00: `station_information`, `system_pricing_plan`, `vehicle_types`).
- **Code**: `etl/divvy_bikes/`
- **Tables**: `/opt/airflow/data/warehouse/<layer>.db/<table>` (see `etl/common/paths.py`)

## Flow

Each feed runs `pre_clean >> extract >> bronze >> silver >> gold >> post_clean`.

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/divvy_bikes.py` | `data/raw_data/divvy_bikes/<feed>/extracted_at_<ts>.json` | one JSON file per run |
| Bronze | `transformations/bronze.py` | `bronze.divvy_bikes` (partitioned by `type`) | append, schema can evolve |
| Silver | `transformations/silver.py` | `silver.divvy_bikes_status`, `divvy_station_status`, `divvy_station_information`, `divvy_system_pricing_plan`, `divvy_vehicle_types` | insert only new `(id, last_updated)` |
| Gold | `transformations/gold.py` | `gold.<same names>` | MERGE by id: one row per bike/station/plan |

`pre_clean` moves files from the previous run to `bkp/` and `post_clean` deletes backups older than `n_days`.

## Details

- Silver reads only the latest snapshot (`max(last_updated_ts)`) from bronze, explodes the list in `data` and casts
  every column. An empty snapshot raises `ValueError('No Data')`.
- Silver is idempotent: re-running a task with the same snapshot does not duplicate rows.

```python
# etl/divvy_bikes/transformations/silver.py
append_new(self.spark, df, table_path('silver', 'divvy_bikes_status'),
           keys=['bike_id', 'last_updated'])
```

- Gold keeps one row per key, taken from the latest snapshot in silver:

```python
# etl/divvy_bikes/transformations/gold.py
.merge(df.dropDuplicates(['bike_id']).alias('as_now'), 'as_is.bike_id = as_now.bike_id')
```
