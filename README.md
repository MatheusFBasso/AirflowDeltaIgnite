# AirflowDeltaIgnite
**A lakehouse platform built from scratch: Apache Airflow 3, Spark 4 and Delta Lake running locally in Docker.**

![Airflow-3.4.0](https://img.shields.io/badge/Airflow-3.4.0-blue)
![Spark-4.0.1](https://img.shields.io/badge/Spark-4.0.1-green)
![Delta Lake-4.0.0](https://img.shields.io/badge/Delta_Lake-4.0.0-purple)
![Python-3.12](https://img.shields.io/badge/Python-3.12-yellow)
[![CI](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml/badge.svg)](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml)

Managed platforms such as Databricks hide the runtime: cluster, Delta jars, Spark session, catalog, scheduler.
This project builds that runtime by hand and runs four medallion pipelines on it, so every piece that a managed
platform abstracts (and every way it can break) is visible: image builds, Spark submission, transaction logs,
concurrency, idempotent reruns and tests.

- **Four pipelines, four kinds of source**: an API polled every 20 minutes (Divvy), a paginated API (Open Brewery DB),
  a per-endpoint API (Studio Ghibli) and a daily Kaggle download (Olist).
- **Idempotent by design**: every layer can be rerun or retried without duplicating data.
- **Tested**: pytest with a local Spark + Delta session and GitHub Actions on every push.
- **Documented failures**: three real incidents, with evidence, root cause and the fix, in
  [Incidents and lessons learned](#incidents-and-lessons-learned).

---

## Architecture

```mermaid
flowchart LR
    subgraph sources["Sources"]
        divvy["Divvy GBFS<br/>every 20 min"]
        brewery["Open Brewery DB"]
        ghibli["Studio Ghibli API"]
        olist["Kaggle: Olist"]
    end

    subgraph airflow["Airflow 3 - LocalExecutor"]
        dagp["DAG processor"]
        sched["Scheduler"]
        api["API server + UI :8081"]
    end

    subgraph spark["Spark 4 standalone"]
        master["Master :8080"]
        worker["Worker"]
    end

    subgraph lake["Delta Lake - ./data/warehouse"]
        bronze[("bronze")] --> silver[("silver")] --> gold[("gold")]
    end

    pg[("Postgres 16<br/>Airflow metadata")]
    jupyter["Jupyter :8888"]
    raw["raw JSON / CSV<br/>./data/raw_data"]

    sources -->|"extract task (Python)"| raw
    sched -->|"spark-submit, client mode"| master
    master --> worker
    raw -->|"read by Spark"| worker
    worker --> lake
    dagp --> pg
    sched <--> api
    api --> pg
    jupyter --> lake
```

Each pipeline is a DAG of `pre_clean >> extract >> bronze >> silver >> gold >> post_clean`. The extract step runs in
Python inside Airflow; every Spark step is a `spark-submit` created by one factory (`common.airflow_tasks.spark_task`),
so connection, Delta settings and resources are defined once.

| Pipeline | Source | Schedule | Docs |
|---|---|---|---|
| Divvy Bikes | Divvy GBFS feeds (Chicago) | every 20 min (status) / daily (info, pricing) | [docs/divvy.md](docs/divvy.md) |
| Brewery | Open Brewery DB API | daily | [docs/brewery.md](docs/brewery.md) |
| Ghibli | Studio Ghibli API | daily | [docs/ghibli.md](docs/ghibli.md) |
| Olist | Kaggle dataset | daily | [docs/olist.md](docs/olist.md) |

---

## Design decisions

**1. Build the runtime instead of using a managed one.**
Airflow 3 (API server, scheduler and DAG processor as separate services), a Spark standalone cluster and Delta jars
baked into the images, all versions set in `.env` and passed as build args.
*Trade-off*: the guarantees a managed platform gives for free become my problem, such as concurrent commits on local
disk ([incident 3](#3-corrupted-delta-commits-with-two-writers-on-the-same-table)).

**2. Every write is idempotent, with the cheapest pattern that is safe for its layer.**

| Where | Pattern | Why |
|---|---|---|
| Divvy silver | insert-only MERGE on `(id, last_updated)` (`append_new`) | a retry of the same snapshot adds nothing |
| Brewery daily, Olist bronze | `replaceWhere` on the load date | reruns on the same day replace their own partition |
| Brewery current table | MERGE by `id` that rewrites only changed rows | a run with no changes writes almost nothing |
| Ghibli silver | MERGE by `id` after `dropDuplicates(id)` | one row per entity; MERGE fails on duplicate source keys |
| Golds | overwrite with the latest snapshot or load | gold is the current state, so rows that left the source must go ([incident 4](#4-divvy-gold-kept-bikes-that-no-longer-exist)) |

*Trade-off*: MERGE costs more than a blind append. It pays off on the first retry.

**3. One writer per Delta table.**
Delta on a local disk only guarantees concurrent commits inside one Spark driver, and each Airflow task is a
separate driver. Each Divvy feed therefore has its own bronze table instead of a shared one.
*Trade-off*: five bronze tables instead of one, in exchange for parallel tasks and a clean schema per feed.

**4. Spark in client mode, submitted by Airflow.**
The driver runs in the scheduler container, so the Spark output lands in the Airflow task log and a failed job fails
the task with its traceback.
*Trade-off*: drivers use the scheduler's memory, so resources come from `.env` (`SPARK_DRIVER_MEMORY`, ...) and are
sized for the data, not left at large defaults.

**5. Checks fail the task instead of publishing bad data.**
Unique id in Brewery silver, total of extracted breweries against the API's `/meta`, non-empty snapshots in Divvy and
Ghibli silver (`raise_if_empty`), and a schema per Olist silver table: types, column order and required columns.
*Trade-off*: each check is an extra Spark job (a `count`), cheap at this size.

**6. Small files are compacted by the job that wrote them.**
Each Divvy run appends one small file per table, about 26,000 a year. Delta auto compaction
(`spark.databricks.delta.autoCompact.enabled`, set for every Spark task) rewrites them after a write, inside the same
job, once a table has 50 small files. A separate `OPTIMIZE` job would be a second writer
([incident 3](#3-corrupted-delta-commits-with-two-writers-on-the-same-table)). The `DeltaMaintenance` DAG only runs
`VACUUM` (daily, 7-day retention) with its log entries turned off, so it deletes old files without committing.
*Trade-off*: the write that triggers a compaction takes longer, and time travel is limited to 7 days.

---

## Incidents and lessons learned

### 1. Gold counts four times too high, and longitude equal to latitude
- **Symptom**: `gold.countries_brewery_type_num` summed 38,236 breweries; the API had 9,559.
- **Cause**: the Brewery DAG ran every 20 minutes and silver *appended* the full snapshot to `brewery_daily` on every
  run; gold read the whole table. Four runs that day gave 4 × 9,559. Reviewing the same file showed that `longitude`
  was built from the `latitude` column: all 9,559 rows had both values equal.
- **Fix**: `replaceWhere` on the day's partition, gold reads only the latest partition, longitude from its own column.
- **Guard**: `tests/test_brewery_silver.py`.
- **Lesson**: a schedule that runs more often than the partition grain needs an idempotent write, not an append.

### 2. `isEmpty()` returned `True` for a DataFrame with 2,085 rows
- **Symptom**: Divvy `silver_station_status` failed with "No Data", while the latest bronze snapshot had 2,085 stations.
- **Investigation**: on the same files, `count()` returned 2,085 and `isEmpty()` returned `True`. With
  `spark.sql.optimizer.nestedSchemaPruning.enabled=false`, `isEmpty()` was correct.
- **Cause**: the shared bronze table merged the schemas of `station_status` and `station_information` in one
  `data.stations` column. `isEmpty()` projects no columns, so Spark reads a single nested field to count the array
  elements, and the field it chose does not exist in the `station_status` files. The whole array was read as null.
- **Fix**: `raise_if_empty()` uses `count()`, and splitting the bronze per feed (incident 3) removed the mixed schema.
- **Guard**: `tests/test_utils.py::test_raise_if_empty_sees_rows_when_a_nested_field_is_missing_in_the_file`.

### 3. Corrupted Delta commits with two writers on the same table
- **Symptom**: bronze tasks failed with `ChecksumException` on `_delta_log/00000000000000000028.json` and `...029.json`.
- **Investigation**: both JSON files were valid, but the Hadoop `.crc` next to commit 29 covered at most 1,024 bytes
  while the file had 1,030. A scan of all 428 checksums in the warehouse found mismatches only in
  `bronze.divvy_bikes`, the only table written by several tasks at the same time.
- **Cause**: two `spark-submit` jobs committed the same version at the same moment. On the Docker Desktop mount the
  second commit file replaced the first, leaving the first one's checksum. The Delta docs state that the local file
  system may not support concurrent transactional writes.
- **Fix**: moved the inconsistent checksum files out of the log (Spark and Delta rebuild them) and split the table into
  one bronze table per feed (`etl/divvy_bikes/maintenance/split_bronze_by_feed.py` migrated the history).
- **Lesson**: on object storage with commit coordination, concurrent appends to one Delta table are fine; on a local
  disk, keep one writer per table.

### 4. Divvy gold kept bikes that no longer exist
- **Symptom**: `gold.divvy_bikes_status` had 8,587 bikes, while the latest snapshot in silver had 1,889.
- **Cause**: gold was a MERGE by `bike_id` that only updated and inserted. GBFS rotates bike ids after every trip, so
  each rental left a row that was never updated again: 6,698 rows (78%) were older than the latest snapshot. The
  station tables had the same problem on a small scale (28 stations no longer in the feed).
- **Fix**: gold is overwritten with the latest snapshot (`latest_snapshot` in `etl/divvy_bikes/transformations/gold.py`),
  which also replaced five copies of the same MERGE.
- **Guard**: `tests/test_divvy_gold.py`.
- **Lesson**: a current-state table needs deletes too; an upsert alone keeps everything that ever appeared.

### 5. A missing CSV option added 4,938 broken review rows
- **Symptom**: once Olist silver applied its declared schema, `olist_order_reviews_dataset` failed with 2,237 rows
  without `review_id` or `order_id`.
- **Cause**: review comments have line breaks and quotes inside quoted fields, and bronze read the CSV line by line.
  The file gave 104,162 rows instead of the 99,224 reviews. The schema had never been applied before (the one for
  `order_items` was even a copy of `orders`), so the broken rows reached silver unnoticed.
- **Fix**: bronze reads the CSVs with `multiLine` and `escape`, and silver applies the schema of each table: types,
  column order and required columns.
- **Guard**: `tests/test_olist_silver.py`.
- **Lesson**: a declared schema is only a contract if a step enforces it.

### 6. Seller revenue 27% higher than all the payments
- **Symptom**: summed over all sellers, the revenue in `gold.olist_sellers_performance` was 20.3M, while all the
  payments in the dataset add up to 16.0M. The top seller had 507,167; its own items add up to 239,536.
- **Cause**: revenue came from the order payments joined to the order items. An order with several items counted its
  payment once per item (9,803 orders have 2+ items), and an order with several sellers credited the whole payment to
  each of them (1,278 orders).
- **Fix**: revenue is the sum of the seller's items (price + freight): 15.84M in total, the same as all the items.
  The table also moved to English, and the text column listing each seller's delivery classes became numeric columns
  (`on_time_pct`, `avg_days_vs_estimate`) that a BI tool can chart.
- **Guard**: `tests/test_olist_gold.py`.
- **Lesson**: sum a fact at its own grain; joining two facts on a shared key multiplies the rows.

---

## Getting Started

### Prerequisites
- Docker Desktop
- Git

### Quick Start

```bash
git clone https://github.com/MatheusFBasso/AirflowDeltaIgnite.git
cd AirflowDeltaIgnite
cp .env.example .env          # fill in the secrets; Kaggle credentials are needed for the Olist DAG
docker compose up --build -d
```

| UI | URL |
|---|---|
| Airflow (API server + UI) | http://localhost:8081 (login: `AIRFLOW_ADMIN_USER`/`AIRFLOW_ADMIN_PASSWORD` from `.env`, airflow/airflow by default) |
| Spark Master | http://localhost:8080 |
| Spark History | http://localhost:18080 |
| Jupyter Lab | http://localhost:8888/?token=`<JUPYTER_TOKEN from .env>` |

New DAGs start paused: un-pause them in the Airflow UI and trigger a run. The Delta tables appear under
`./data/warehouse`.

### Sharing tables as CSV
Trigger the `ExportCsv` DAG with the tables to export: a layer (`gold`, the default) or `layer.table` names, e.g.
`gold.brewery,silver.olist_orders_dataset`. Each table becomes one file in `./data/exports/` (`gold.brewery.csv`),
UTF-8 with BOM so Excel keeps the accents; choose the `;` separator for Excel in pt-BR. Nested columns are written as
JSON. Each export overwrites the previous file of that table. From the command line:

```bash
docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/exports/to_csv.py gold --sep ";"
```

<details>
<summary>Upgrading from the Airflow 2 version of this project</summary>

The Airflow 3 setup uses Postgres 16 in a new volume, so the Airflow metadata (DAG runs, task history) starts empty.
The Delta tables in `./data` are not touched. Add `AIRFLOW_JWT_SECRET` and `AIRFLOW_FERNET_KEY` to your `.env`
(see `.env.example`), then:

```bash
docker compose down --remove-orphans      # also removes the old airflow-webserver container
docker compose up --build -d
docker volume rm airflowdeltaignite_postgres-db   # optional: the old Postgres 13 volume
```

Tables written by the older version need two one-off migrations (pause the DAGs first; both skip tables that are
already migrated):

```bash
docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/divvy_bikes/maintenance/split_bronze_by_feed.py
docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/maintenance/rename_load_date.py
```
</details>

### Configuration
Everything that changes between machines lives in `.env`:

- **Versions**: `AIRFLOW_VERSION`, `SPARK_VERSION`, `DELTA_VERSION` are passed to both images as build args.
  After changing them, run `docker compose build`. Keep `pyproject.toml` on the same Spark and Delta versions.
- **Spark resources**: `SPARK_WORKER_CORES`/`SPARK_WORKER_MEMORY` size the worker, and
  `SPARK_EXECUTOR_CORES`/`SPARK_EXECUTOR_MEMORY`/`SPARK_DRIVER_MEMORY` are used by every Spark task.
- **Secrets**: `AIRFLOW_SECRET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_FERNET_KEY`, `JUPYTER_TOKEN`, `KAGGLE_USERNAME`, `KAGGLE_KEY`.
- **Logins**: `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` and `POSTGRES_PASSWORD`. Set them before the first start:
  later changes do not update the existing user or database.
- **Spark connection**: defined by `AIRFLOW_CONN_SPARK_CONN` in `docker-compose.yml`, so it does not depend on the database.

---

## Tests and Lint

The tests run Spark locally with Delta (the Delta jar is downloaded from Maven on the first run, Java 17+ is needed).

```bash
uv sync                          # creates .venv with pyspark, delta-spark, pytest and ruff
uv run ruff check etl dags tests
uv run pytest
```

GitHub Actions runs the same commands on every push and pull request (`.github/workflows/ci.yml`).

---

## Project Structure

```
AirflowDeltaIgnite/
├── .github/workflows/      # CI: ruff + pytest
├── conf/                   # Spark configurations (log4j, defaults)
├── dags/                   # Airflow DAGs for each project
├── data/                   # Raw files and Delta tables (not versioned)
├── docs/                   # One page per pipeline
├── etl/                    # ETL Python code (API clients, transformations)
│   ├── benchmarks/         # Delta small files benchmark
│   ├── common/             # Paths, Spark session, HTTP and Delta helpers, Airflow task factory
│   ├── exports/            # Delta tables to CSV files (data/exports)
│   └── maintenance/        # VACUUM of every Delta table
├── notebooks/              # Jupyter notebooks for analysis
├── tests/                  # Pytest suite
├── .env.example            # Template for .env: versions, secrets and Spark resources
├── docker-compose.yml      # All services
├── pyproject.toml          # Local environment for tests, lint and notebooks (uv)
└── requirements.txt        # Extra libraries for the Airflow image
```

<details>
<summary>Delta Lake warehouse</summary>

```
data/
└── warehouse/
    ├── bronze.db/
    │   ├── divvy_bike_status
    │   ├── divvy_station_information
    │   ├── divvy_station_status
    │   ├── divvy_system_pricing_plan
    │   ├── divvy_vehicle_types
    │   ├── ghibli_films
    │   ├── ghibli_locations
    │   ├── ghibli_people
    │   ├── ghibli_species
    │   ├── ghibli_vehicles
    │   ├── olist_customers_dataset
    │   ├── olist_geolocation_dataset
    │   ├── olist_order_items_dataset
    │   ├── olist_order_payments_dataset
    │   ├── olist_order_reviews_dataset
    │   ├── olist_orders_dataset
    │   ├── olist_products_dataset
    │   ├── olist_sellers_dataset
    │   └── olist_product_category_name_translation
    │
    ├── silver.db/
    │   ├── brewery
    │   ├── brewery_daily
    │   ├── divvy_bikes_status
    │   ├── divvy_station_information
    │   ├── divvy_station_status
    │   ├── divvy_system_pricing_plan
    │   ├── divvy_vehicle_types
    │   ├── ghibli_films
    │   ├── ghibli_locations
    │   ├── ghibli_people
    │   ├── ghibli_species
    │   ├── ghibli_vehicles
    │   ├── olist_customers_dataset
    │   ├── olist_geolocation_dataset
    │   ├── olist_order_items_dataset
    │   ├── olist_order_payments_dataset
    │   ├── olist_order_reviews_dataset
    │   ├── olist_orders_dataset
    │   ├── olist_products_dataset
    │   ├── olist_sellers_dataset
    │   └── olist_product_category_name_translation
    │
    └── gold.db/
        ├── countries_brewery_type_num
        ├── divvy_bikes_status
        ├── divvy_station_information
        ├── divvy_station_status
        ├── divvy_system_pricing_plan
        ├── divvy_vehicle_types
        ├── olist_delivery_time_table
        └── olist_sellers_performance
```
</details>

---

## Adding a New Project

1.  **Create the folders**: `dags/<project>/` and `etl/<project>/` (`apis/`, `transformations/`, `utils/paths.py`).
2.  **Paths**: use `common.paths.table_path('silver', '<table>')` for Delta tables and build the raw folder from `common.paths.RAW_PATH`.
3.  **Spark steps**: create them with `common.airflow_tasks.spark_task(...)`, which applies the connection, the Delta settings and the resources from `.env`.
4.  **Extract and writes**: fetch with `common/extract.py` (`get_json`, `save_json`) and write with the helpers in `common/utils.py` (`write_table` with `replace_where`, `append_new`, `upsert`, `latest_rows`) so reruns stay idempotent, and give each table a single writer.
5.  **Restart Airflow**: new DAGs appear automatically. If you change files outside `dags`, restart the services:
    `docker compose restart airflow-scheduler airflow-dag-processor airflow-apiserver`

---

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
