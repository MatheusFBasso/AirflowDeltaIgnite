# Changelog

## 3.2.0

Object storage, a modular stack and run records for every extract.

### Added
- Run records: every extract runs inside `extract_run()`, which counts its requests, HTTP retries, records, bytes and
  seconds, logs one summary line and appends a row to `extract_runs` in the Postgres database `ops` (created by
  `metastore-init`). The Superset dashboard "Pipeline health" shows the latest run of each extract, runs per day by
  status, durations and the Divvy volumes per run.
- SeaweedFS 4.56 as the object storage: the Delta tables (`s3a://lakehouse/warehouse`) and the checkpoints of the
  Declarative Pipelines (`s3a://lakehouse/pipelines`) live in the `lakehouse` bucket, which `weed mini` creates with
  the S3 user of `.env` (`S3_ACCESS_KEY`, `S3_SECRET_KEY`). Admin UI at http://localhost:12535.
- S3A connector in both Spark images (hadoop-aws 3.5.0 with the AWS SDK bundle). Superset reads the bucket through
  DuckDB's httpfs, with a secret saved at every start (`superset/bootstrap.py`).
- Compose profiles: `streaming` (Kafka, Kafka UI, producer), `bi` (Superset) and `tools` (Jupyter Lab, Spark History
  Server), chosen with `COMPOSE_PROFILES`.
- `maintenance/to_object_storage.py` copies the 3.1 warehouse and checkpoints to the bucket and moves the locations
  of the Hive metastore (`common.metastore.relocate`).

### Changed
- The extract tasks retry rate limits and server errors (429, 5xx) inside the task, with growing waits, before failing.
- `WAREHOUSE_PATH` comes from the environment (a local folder when unset, as in the tests).
- VACUUM, the CSV export and the notebook helper list the tables through Hadoop's FileSystem
  (`common.utils.delta_tables`), on the bucket or on a local folder.
- Superset no longer mounts `./data`.

### Fixed
- A `spark-submit` typed in the Airflow containers (CSV export, migrations, benchmark) failed with
  `Invalid maximum heap size: -Xmxauto` since 3.1: Spark reads `SPARK_DRIVER_MEMORY` itself, and `.env` says `auto`.
  `conf/spark-env.sh` now turns `auto` into the planned sizes for every Spark command.
- The dashboard import at start now overwrites the database, datasets and charts too (`superset/bootstrap.py`, as an
  assets bundle): `superset import-dashboards` kept existing ones as they were, so changes in the repo never reached
  an existing Superset.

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
