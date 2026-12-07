# AirflowDeltaIgnite
**A lakehouse platform built from scratch: Apache Airflow 3, Spark 4 and Delta Lake running locally in Docker.**

![Airflow-3.4.0](https://img.shields.io/badge/Airflow-3.4.0-blue)
![Spark-4.2.1](https://img.shields.io/badge/Spark-4.2.1-green)
![Delta Lake-4.4.0](https://img.shields.io/badge/Delta_Lake-4.4.0-purple)
![Kafka-4.4.0](https://img.shields.io/badge/Kafka-4.4.0-black)
![Superset-6.1.0](https://img.shields.io/badge/Superset-6.1.0-teal)
![SeaweedFS-4.56](https://img.shields.io/badge/SeaweedFS-4.56-lightgrey)
![Python-3.12](https://img.shields.io/badge/Python-3.12-yellow)
[![CI](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml/badge.svg)](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml)

Managed platforms such as Databricks hide the runtime: cluster, Delta jars, Spark session, catalog, scheduler.
This project builds that runtime by hand and runs four medallion pipelines on it, so every piece that a managed
platform abstracts (and every way it can break) is visible: image builds, Spark submission, transaction logs,
concurrency, idempotent reruns and tests.

- **Four pipelines, four kinds of source**: an API polled every 20 minutes (Divvy), a paginated API (Open Brewery DB),
  a per-endpoint API (Studio Ghibli) and a daily Kaggle download (Olist).
- **Streaming next to batch**: Divvy station status flows through Kafka into a Spark Declarative Pipeline (streaming
  table + materialized views), run through a Spark Connect server.
- **BI on the lakehouse**: a Superset dashboard reads the gold Delta tables through DuckDB, kept as code in the repo.
- **Object storage**: the Delta tables and the pipeline checkpoints live in an S3 bucket (SeaweedFS), written through
  the same S3A connector as a cloud lakehouse. Streaming, BI and notebooks are compose profiles that can be left off.
- **Idempotent by design**: every layer can be rerun or retried without duplicating data.
- **Observable**: every extract records its run (records, requests, HTTP retries, duration, status) in Postgres, and a
  Superset dashboard shows the health of each pipeline.
- **Tested**: pytest with a local Spark + Delta session and GitHub Actions on every push.
- **Documented failures**: eight real incidents, with evidence, root cause and the fix, in
  [Incidents and lessons learned](#incidents-and-lessons-learned).

The whole design in 8 pages: [architecture and design overview (PDF)](docs/AirflowDeltaIgnite-architecture.pdf).

---

## Architecture

```mermaid
flowchart TB
    sources["Sources<br/>Divvy GBFS · Open Brewery DB · Studio Ghibli · Kaggle"]

    subgraph airflow["Airflow 3 · LocalExecutor"]
        api["API server + UI :8081"]
        sched["Scheduler"]
        dagp["DAG processor"]
    end

    subgraph streaming["Streaming"]
        producer["divvy-producer<br/>every minute"]
        kafka[("Kafka<br/>UI :8082")]
    end

    subgraph spark["Spark 4.2 standalone · auto-sized"]
        master["Master :8080"]
        worker["Worker"]
        connect["Spark Connect :15002<br/>Declarative Pipelines"]
        history["History :18080"]
    end

    raw["Raw files<br/>./data/raw_data"]
    lake[("SeaweedFS · S3 API :8333<br/>bucket lakehouse<br/>Delta tables + checkpoints")]
    pg[("Postgres 16<br/>Airflow metadata<br/>Hive metastore<br/>extract runs")]
    superset["Superset :8088<br/>via DuckDB"]
    jupyter["Jupyter :8888"]

    sources -->|"extract task"| raw
    sources -->|"station_status"| producer --> kafka
    sched -->|"spark-submit"| master --> worker
    sched -->|"pipeline run, every 5 min"| connect
    kafka -->|"new offsets"| connect
    connect --> worker
    raw --> worker
    worker -->|"s3a://"| lake
    connect -->|"catalog"| pg
    sched <--> api
    api --> pg
    dagp --> pg
    lake -->|"gold, s3://"| superset
    pg -->|"run records"| superset
    lake --> jupyter

    classDef airflowStyle fill:#EEEDFE,stroke:#534AB7,color:#26215C
    classDef sparkStyle fill:#FAECE7,stroke:#993C1D,color:#4A1B0C
    classDef kafkaStyle fill:#E1F5EE,stroke:#0F6E56,color:#04342C
    classDef storageStyle fill:#E6F1FB,stroke:#185FA5,color:#042C53
    class api,sched,dagp airflowStyle
    class master,worker,connect,history sparkStyle
    class producer,kafka kafkaStyle
    class lake storageStyle
```

Kafka and the producer (profile `streaming`), Superset (`bi`), Jupyter and the History Server (`tools`) are compose
profiles: `COMPOSE_PROFILES` in `.env` picks the ones that start with the core.

### Data paths

Colors show what runs each step: Airflow (purple), Spark (orange), Kafka (green). Every Delta table (cylinder) lives in
the SeaweedFS bucket.

```mermaid
flowchart LR
    subgraph batch["Batch · Airflow, every 20 min or daily"]
        direction LR
        ex["Extract<br/>Python task"] --> rawb["Raw files"] --> b1[("Bronze<br/>append")] --> s1[("Silver<br/>idempotent")] --> g1[("Gold<br/>current state")]
    end

    subgraph stream["Stream · Divvy station status, every 5 min"]
        direction LR
        pr["Producer<br/>every minute"] --> topic[("Kafka topic<br/>kept 7 days")] --> run["Pipeline run<br/>Spark Connect"] --> b2[("Bronze events<br/>new offsets")] --> g2[("Gold views<br/>recomputed")]
    end

    subgraph serve["Serve · no Spark"]
        direction LR
        duck["DuckDB<br/>delta_scan on S3"] --> ss["Superset"] --> dash["Divvy dashboard<br/>map + 24h trend"]
    end

    g1 --> duck
    g2 --> duck

    classDef airflowStyle fill:#EEEDFE,stroke:#534AB7,color:#26215C
    classDef sparkStyle fill:#FAECE7,stroke:#993C1D,color:#4A1B0C
    classDef kafkaStyle fill:#E1F5EE,stroke:#0F6E56,color:#04342C
    class ex airflowStyle
    class b1,s1,g1,run,b2,g2 sparkStyle
    class pr,topic kafkaStyle
```

Each pipeline is a DAG of `pre_clean >> extract >> bronze >> silver >> gold >> post_clean`. The extract step runs in
Python inside Airflow; every Spark step is a `spark-submit` created by one factory (`common.airflow_tasks.spark_task`),
so connection, Delta settings and resources are defined once.

Divvy station status runs as a stream: `divvy-producer` publishes the feed to Kafka every minute, and every 5 minutes
Airflow runs a Spark Declarative Pipeline (`etl/divvy_bikes/streaming/`) that appends only the new messages to bronze
and recomputes two gold materialized views. The run goes through the Spark Connect server, whose catalog is a Hive
metastore in Postgres, and is created by a second factory (`common.airflow_tasks.pipeline_task`). Every table lives
in the `lakehouse` bucket of SeaweedFS (`s3a://lakehouse/warehouse/<layer>.db/<table>`), and Superset reads the gold
tables from it through DuckDB.

| Pipeline | Source | Schedule | Docs |
|---|---|---|---|
| Divvy Bikes | Divvy GBFS feeds (Chicago) | every 20 min (bike status) / daily (info, pricing) | [docs/divvy.md](docs/divvy.md) |
| Divvy station status stream | Kafka topic `divvy.station_status` | every 5 min (`DivvyStationStatusStream`) | [docs/divvy.md](docs/divvy.md#streaming-station-status) |
| Brewery | Open Brewery DB API | daily | [docs/brewery.md](docs/brewery.md) |
| Ghibli | Studio Ghibli API | daily | [docs/ghibli.md](docs/ghibli.md) |
| Olist | Kaggle dataset | daily | [docs/olist.md](docs/olist.md) |

---

## Design decisions

**1. Build the runtime instead of using a managed one.**
Airflow 3 (API server, scheduler and DAG processor as separate services), a Spark standalone cluster and Delta jars
baked into the images, all versions set in `.env` and passed as build args.
*Trade-off*: the guarantees a managed platform gives for free become my problem, such as concurrent commits on local
disk and S3 ([incident 3](#3-corrupted-delta-commits-with-two-writers-on-the-same-table)).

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
Delta's default log stores for a local disk and for S3 only guarantee concurrent commits inside one Spark driver,
and each Airflow task is a separate driver. Each Divvy feed therefore has its own bronze table instead of a shared one.
*Trade-off*: five bronze tables instead of one, in exchange for parallel tasks and a clean schema per feed.

**4. Spark in client mode, submitted by Airflow.**
The driver runs in the scheduler container, so the Spark output lands in the Airflow task log and a failed job fails
the task with its traceback.
*Trade-off*: drivers use the scheduler's memory, so every size comes from one plan (`etl/common/resources.py`): it
reads the CPUs and memory Docker gives the containers and splits them between the other services, up to 3 drivers
and the worker, with 1 core kept for the Spark Connect server; each task gets a third of the worker, so 3 tasks run
side by side. On Windows and macOS that is Docker Desktop's VM, not the whole machine.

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

**7. Station status as a stream: Kafka, a Declarative Pipeline and Spark Connect.**
GBFS only shows the current state, so a minute that is not collected is lost. A producer collects every minute and
Kafka keeps the messages for 7 days, so processing can be late, restart or replay without losing data. The pipeline
is declarative (`@dp.table`, `@dp.materialized_view`): the streaming table reads only the offsets not read before
(kept in its checkpoint) and the views are recomputed from it. Runs go through a long-running Spark Connect server
on the cluster (a run takes seconds, with no JVM start), whose catalog is a Hive metastore in Postgres: the pipeline
tables must outlive each run.
*Trade-off*: four more services (Kafka, producer, Spark Connect, metastore-init), and open-source pipelines run when
triggered, not continuously, so gold is as fresh as the last run (Airflow triggers one every 5 minutes).

**8. Dashboards read Delta through DuckDB and live in the repo.**
Superset queries the gold Delta files with DuckDB's `delta` extension: no Spark resources for BI and sub-second
queries at this size. The dashboard is YAML in `superset/dashboards/`, imported on every start, so a fresh clone shows
it.
*Trade-off*: DuckDB is a second reader of the same files (safe: each query reads one Delta snapshot), and changes made
in the Superset UI must be exported back into the folder.

**9. Tables on object storage: SeaweedFS behind the S3 API.**
The Delta tables and the pipeline checkpoints live in a bucket (`s3a://lakehouse`), written through Hadoop's S3A
connector and the S3 API, as on Amazon S3: moving to a cloud bucket changes settings (endpoint, keys, bucket name),
not code. SeaweedFS (Apache 2.0) instead of MinIO, whose open-source repository was archived in 2026 and no longer
ships images; one container (`weed mini`) creates the bucket and the user on its first start, and DuckDB reads the
same bucket for Superset. Code that listed the warehouse folder (VACUUM, CSV export, notebooks) lists through Hadoop's
FileSystem, so it works on the bucket and on a local folder (the tests). Raw files stay on the local disk: they are a
landing zone that the extract and cleanup tasks manage with shell commands.
*Trade-off*: the S3A connector brings the AWS SDK bundle (~690 MB in each Spark image), a rename is a copy, and
Delta's S3 log store, like the local one, needs one writer per table (decision 3).

**10. Every extract leaves a record, and the record lives in Postgres.**
Each extract task runs inside `extract_run()` (`etl/common/extract.py`). Its requests go through one HTTP session that
retries rate limits and server errors (429, 5xx) with growing waits, so a passing hiccup does not fail the task. At
the end, one line in the task log sums the run up (records, requests, retries, MB, seconds, success or failure) and
one row goes to `ops.extract_runs` in Postgres. The Superset dashboard "Pipeline health" reads that table: the latest
run of each extract with the hours since its last success, runs per day by status, durations by source and the Divvy
volumes per run. Run records are small appends from tasks that run side by side, which Postgres takes as they come;
as a Delta table they would need one writer at a time and leave a small file per run.
*Trade-off*: Superset reaches one more database, and a run that cannot be recorded is only logged (recording never
fails an extract), so the dashboard can miss a run that the task log still shows.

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

### 7. The metastore deadlocked on its first table
- **Symptom**: the first pipeline run stopped after `Starting run...`. Bronze had only its `CREATE TABLE` commit, and
  the next run failed with `DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION`.
- **Evidence**: in `pg_stat_activity` of the `metastore` database, one session was `idle in transaction` after
  `INSERT INTO "TABLE_PARAMS"`, and another was waiting on a lock in
  `ALTER TABLE "TBL_PRIVS" ADD CONSTRAINT ... REFERENCES "TBLS"`.
- **Cause**: the metastore created its own tables on first use (`datanucleus.schema.autoCreateAll`). Saving the table
  needed `TBL_PRIVS`, created on a second connection; its foreign key to `TBLS` waited for the open transaction that
  was inserting into `TBLS`, which waited for it. Postgres cannot see the cycle, since one side waits on the client.
  On Derby, used in the local tests, the same flow passed.
- **Fix**: `metastore-init` creates the whole schema with Hive's own Postgres script, as `schematool` does; lazy
  creation is off and schema verification on, so a missing schema fails at once instead of being created mid-query.
- **Lesson**: on-the-fly schema creation is for an embedded test database; a shared one gets its schema up front.

### 8. A materialized view one run behind its source
- **Symptom**: after each run, `gold.divvy_station_status_now` showed the previous snapshot while bronze already had
  the new one.
- **Evidence**: the run log showed the view `PLANNING` before the streaming table had `COMPLETED`. A small pipeline
  with one variant per view isolated the operations that caused it.
- **Cause**: in Spark 4.2.1 Declarative Pipelines, a query using `withColumn`, `struct('*')` or `dropDuplicates` did not
  register that it reads the events table, so the view ran in parallel and read bronze before the new commit.
- **Fix**: the same logic with one `select` and a `groupBy` (`max` instead of `dropDuplicates`), with the fields
  listed by name (`events.columns` is not allowed inside a pipeline query anyway).
- **Guard**: the run log order: each view must start `PLANNING` after the table it reads has `COMPLETED`.
- **Lesson**: a declarative graph is only as good as its dependency detection; check the order a run executes, not
  only the numbers it produces.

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
| Superset (Divvy, Pipeline health) | http://localhost:8088 (login: `SUPERSET_ADMIN_USER`/`SUPERSET_ADMIN_PASSWORD` from `.env`, admin/admin by default) |
| Kafka UI | http://localhost:8082 |
| SeaweedFS admin (bucket `lakehouse`) | http://localhost:12535 (login: `S3_ACCESS_KEY`/`S3_SECRET_KEY` from `.env`, admin/change-me by default) |
| S3 API (SeaweedFS) | http://localhost:8333, for any S3 client (path-style, same keys) |

Superset needs the `bi` profile, Kafka UI `streaming`, Jupyter and Spark History `tools` (all on in `.env.example`).
New DAGs start paused: un-pause them in the Airflow UI and trigger a run. The Delta tables appear in the bucket
`lakehouse`, under `warehouse/<layer>.db/<table>`.

The station status stream runs by itself once the `DivvyStationStatusStream` DAG is un-paused: `divvy-producer`
publishes every minute and the DAG runs the pipeline every 5 minutes. To run the pipeline by hand:

```bash
docker compose exec -e SPARK_REMOTE=sc://spark-connect:15002 airflow-scheduler \
  python -m pyspark.pipelines.cli run --spec /opt/airflow/etl/divvy_bikes/streaming/spark-pipeline.yml
```

The Divvy dashboard needs its gold tables: one run of this pipeline and one of the `DivvyBikesDagInfoPricing` DAG
(station names and positions).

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

<details>
<summary>Upgrading from 3.0</summary>

3.1 moves to Spark 4.2.1 and Delta 4.4.0 and adds Kafka, the Spark Connect server, the Hive metastore and Superset.
The existing Delta tables are read as they are. In `.env`, set `SPARK_VERSION=4.2.1` and `DELTA_VERSION=4.4.0`, add
`SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` and `SUPERSET_SECRET_KEY`, and set the five Spark resource lines to
`auto` (see `.env.example`). Then:

```bash
docker compose build
docker compose up -d
docker compose logs metastore-init     # ends with: Metastore databases: ['bronze', 'default', 'gold', 'silver']
docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/maintenance/rename_load_date.py
```

The last command renames the load column of the 3.0 tables to `load_date` (pause the DAGs first; it skips tables
already migrated). Un-pause `DivvyStationStatusStream`. The batch tables `bronze`/`silver`/`gold.divvy_station_status` are no longer
updated (station status is the stream now) and stay as history.
</details>

<details>
<summary>Upgrading from 3.1</summary>

3.2 moves the Delta tables and the pipeline checkpoints from `./data` to the SeaweedFS bucket and splits the services
into compose profiles. Add `COMPOSE_PROFILES`, `S3_ACCESS_KEY` and `S3_SECRET_KEY` to `.env` (see `.env.example`;
without `COMPOSE_PROFILES` only the core starts). Pause every DAG in the Airflow UI first: a stream run before the
copy would start a new checkpoint in the bucket and read Kafka again from the start. Then:

```bash
docker compose build                   # both Spark images download the S3A connector (~690 MB)
docker compose up -d
docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/maintenance/to_object_storage.py
docker compose restart spark-connect   # drops what the server cached about the old table locations
```

The script copies each table of `./data/warehouse` (its log and the files of its current version, so older versions
and leftovers of aborted writes stay behind) and `./data/pipelines` to the bucket, and moves the locations kept in
the Hive metastore. `metastore-init` also creates the Postgres database `ops`, where the extracts record their runs.
Un-pause the DAGs, and delete the two local folders once they run on the bucket.
</details>

### Configuration
Everything that changes between machines lives in `.env`:

- **Versions**: `AIRFLOW_VERSION`, `SPARK_VERSION`, `DELTA_VERSION` are passed to both images as build args.
  After changing them, run `docker compose build`. Keep `pyproject.toml` on the same Spark and Delta versions.
- **Spark resources**: `SPARK_WORKER_CORES`/`SPARK_WORKER_MEMORY` size the worker, and
  `SPARK_EXECUTOR_CORES`/`SPARK_EXECUTOR_MEMORY`/`SPARK_DRIVER_MEMORY` are used by every Spark task. `auto` (the
  default) sizes them from what Docker gives the containers; a value such as `4` or `8g` overrides it, also for a
  `spark-submit` typed in a container (`conf/spark-env.sh`). See the plan with
  `docker compose exec spark-worker python3 /opt/spark/resources.py`.
- **Profiles**: `COMPOSE_PROFILES` lists the optional parts that start with the core (Spark, Airflow, Postgres,
  SeaweedFS): `streaming`, `bi`, `tools`. Without `streaming`, pause `DivvyStationStatusStream`.
- **Object storage**: `S3_ACCESS_KEY`/`S3_SECRET_KEY` are the keys of the SeaweedFS user and the admin UI login; a
  change applies on the next `docker compose up -d`. The bucket (`lakehouse`) and the endpoint are set in
  `docker-compose.yml` and `conf/spark-defaults.conf`.
- **Secrets**: `AIRFLOW_SECRET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_FERNET_KEY`, `SUPERSET_SECRET_KEY`, `JUPYTER_TOKEN`,
  `KAGGLE_USERNAME`, `KAGGLE_KEY`.
- **Logins**: `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` and
  `POSTGRES_PASSWORD`. Set them before the first start:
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
├── conf/                   # Spark configurations (log4j, defaults, spark-env sizing)
├── dags/                   # Airflow DAGs for each project
├── data/                   # Raw files and CSV exports (not versioned)
├── docs/                   # One page per pipeline, and the architecture overview (PDF)
├── etl/                    # ETL Python code (API clients, transformations)
│   ├── benchmarks/         # Delta small files benchmark
│   ├── common/             # Paths, Spark session, HTTP client with run records, Delta helpers, task factories, setup
│   ├── divvy_bikes/streaming/  # Kafka producer and the Declarative Pipeline of the station status stream
│   ├── exports/            # Delta tables to CSV files (data/exports)
│   └── maintenance/        # VACUUM of every Delta table, one-off migrations
├── notebooks/              # Jupyter notebooks for analysis
├── superset/               # Dashboards as YAML, and bootstrap.py: imports them, saves DuckDB's key to the bucket
├── tests/                  # Pytest suite
├── .env.example            # Template for .env: versions, secrets and Spark resources
├── CHANGELOG.md            # What changed in each version
├── docker-compose.yml      # All services
├── Dockerfile*             # Spark, Airflow and Superset images
├── install-jars.sh         # Delta, Kafka, Postgres and S3A jars added to Spark (both Spark images)
├── with-metastore.sh       # Hive metastore settings for the Spark Connect server
├── pyproject.toml          # Local environment for tests, lint and notebooks (uv)
└── requirements.txt        # Extra libraries for the Airflow image
```

<details>
<summary>Delta Lake warehouse (bucket lakehouse)</summary>

```
s3a://lakehouse/
├── pipelines/                               # checkpoints of the Declarative Pipelines
└── warehouse/
    ├── bronze.db/
    │   ├── divvy_bike_status
    │   ├── divvy_station_information
    │   ├── divvy_station_status
    │   ├── divvy_station_status_events      # stream (Declarative Pipeline)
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
        ├── divvy_station_status_now         # stream (Declarative Pipeline)
        ├── divvy_system_availability        # stream (Declarative Pipeline)
        ├── divvy_system_pricing_plan
        ├── divvy_vehicle_availability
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
