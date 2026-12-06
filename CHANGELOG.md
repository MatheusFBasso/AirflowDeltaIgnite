# Changelog

## 3.1.0

Streaming, BI and Spark 4.2.

### Added
- Divvy station status as a stream: `divvy-producer` publishes the GBFS feed to Kafka (KRaft) every minute, and a Spark
  Declarative Pipeline appends only the new messages to `bronze.divvy_station_status_events` and recomputes
  `gold.divvy_station_status_now` and `gold.divvy_system_availability`. The `DivvyStationStatusStream` DAG runs it
  every 5 minutes through the Spark Connect server (`pipeline_task`).
- Spark Connect server on the cluster with a Hive metastore in Postgres; `metastore-init` creates its schema with
  Hive's script and the bronze/silver/gold databases.
- Superset 6.1 reading the gold Delta tables through DuckDB, with the Divvy dashboard (station map, last 24 hours)
  kept as YAML in `superset/dashboards` and imported on every start. Kafka UI (Kafbat).
- Spark sized from the machine: `auto` in `.env` splits the CPUs and memory Docker gives the containers between the
  other services, the drivers and the worker (`etl/common/resources.py`).
- Table maintenance: auto compaction in the writing job and the `DeltaMaintenance` DAG (VACUUM); CSV export DAG.
- Divvy vehicle availability per station and hour (`gold.divvy_vehicle_availability`).
- Incidents 7 and 8 in the README: the metastore deadlock and the materialized view one run behind.

### Changed
- Spark 4.0.1 to 4.2.1 and Delta 4.0.0 to 4.4.0; `install-jars.sh` adds Delta, the Kafka source and the Postgres
  driver to both Spark images.
- `DivvyBikesDagStatus` runs only bike status; the batch `divvy_station_status` tables are kept as history.
- Olist gold in English, seller revenue from the seller's items; `load_date` as the load column of every table.
- Leaner helpers (`write_table`, `append_new`, `upsert`, `latest_rows`) with tests; retries on every task.

### Fixed
- Olist seller revenue counted an order's payment once per item and once per seller (27% too high).

## 3.0.0

- Airflow 3.4 (API server, scheduler and DAG processor), Postgres 16.
- One bronze table per Divvy feed, so no Delta table has two writers.
- Idempotent writes in every layer, data bug fixes, pytest suite and GitHub Actions CI.
- README case study with design decisions and incidents; Delta small files benchmark.
