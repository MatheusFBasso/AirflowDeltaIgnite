# AirflowDeltaIgnite
**A containerized data engineering platform with Apache Airflow, Spark, and Delta Lake**

![Airflow-2.10.2](https://img.shields.io/badge/Airflow-2.10.2-blue)
![Spark-4.0.1](https://img.shields.io/badge/Spark-4.0.1-green)
![Delta Lake-4.0.0](https://img.shields.io/badge/Delta_Lake-4.0.0-purple)
![Python-3.12](https://img.shields.io/badge/Python-3.12-yellow)
[![CI](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml/badge.svg)](https://github.com/MatheusFBasso/AirflowDeltaIgnite/actions/workflows/ci.yml)

---

## Overview

**AirflowDeltaIgnite** is a fully containerized, modular data engineering platform designed for local development. It integrates:

- **Apache Airflow** to orchestrate ETL workflows.
- **Apache Spark** for distributed data processing.
- **Delta Lake** for reliable and ACID-compliant data storage.
- **Jupyter Lab** for interactive data exploration.

This platform is built to handle multi-project ETL pipelines using the Medallion architecture (raw → bronze → silver → gold), with idempotent writes, data quality checks and API ingestion.

---

## Key Features

| Feature | Description |
|---|---|
| **Medallion Architecture** | Layered data processing from raw landing to aggregated gold tables. |
| **Idempotent Pipelines** | Re-running a task does not duplicate data (`replaceWhere`, insert-only MERGE, MERGE by key). |
| **Multi-Project Support** | Modular structure to support multiple, isolated datasets in one Airflow instance. |
| **Cross-Platform** | Runs on any system with Docker, including Windows, macOS (Intel and Apple Silicon), and Linux. |
| **Automated Setup** | The Spark connection is automatically created when Airflow initializes. |
| **Pre-installed Dependencies** | Delta JARs are pre-installed in the images, so Spark jobs start without downloading packages. |
| **Jupyter Lab Integration** | Interactive PySpark and Delta notebooks available at `localhost:8888`. |
| **Tests and CI** | Pytest suite with a local Spark + Delta session, run on every push by GitHub Actions. |

---

## Project Structure

```
AirflowDeltaIgnite/
├── .github/workflows/      # CI: ruff + pytest
├── conf/                   # Spark configurations (log4j, defaults)
├── dags/                   # Airflow DAGs for each project
├── data/                   # Persistent Delta Lake tables (not versioned)
├── docs/                   # One page per pipeline
├── etl/                    # ETL Python code (transformations, API clients)
│   └── common/             # Shared code: paths, Spark session, Delta helpers, Airflow task factory
├── notebooks/              # Jupyter notebooks for analysis
├── tests/                  # Pytest unit and integration tests
├── .env.example            # Template for .env: versions, secrets and Spark resources
├── docker-compose.yml      # Defines all services and infrastructure
├── pyproject.toml          # Local environment for tests, lint and notebooks (uv)
├── requirements.txt        # Extra libraries for the Airflow image
└── README.md               # This file
```

---

## Pipelines

| Project | Source | Schedule | Docs |
|---|---|---|---|
| Divvy Bikes | Divvy GBFS feeds (Chicago) | every 20 min (status) / daily (info, pricing) | [docs/divvy.md](docs/divvy.md) |
| Brewery | Open Brewery DB API | every 20 min | [docs/brewery.md](docs/brewery.md) |
| Ghibli | Studio Ghibli API | every 20 min | [docs/ghibli.md](docs/ghibli.md) |
| Olist | Kaggle dataset | daily | [docs/olist.md](docs/olist.md) |

---

## Delta Lake Warehouse Structure

The data is organized into a Medallion architecture with three layers:

```
data/
└── warehouse/
    ├── bronze.db/
    │   ├── divvy_bikes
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

---

## Getting Started

### Prerequisites
- Docker Desktop
- Git

### Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/MatheusFBasso/AirflowDeltaIgnite.git
cd AirflowDeltaIgnite

# 2. Create your .env and fill in the secrets (Kaggle credentials are needed for the Olist DAG)
cp .env.example .env

# 3. Build and start the services
docker compose up --build -d
```

| UI | URL |
|---|---|
| Airflow | http://localhost:8081 (login: airflow/airflow) |
| Spark Master | http://localhost:8080 |
| Spark History | http://localhost:18080 |
| Jupyter Lab | http://localhost:8888/?token=`<JUPYTER_TOKEN from .env>` |

### Run a DAG
1.  Go to the Airflow UI → **DAGs**.
2.  Find a DAG (e.g., `DivvyBikesDagStatus`) and un-pause it.
3.  Trigger the DAG and monitor its execution.
4.  Check the `./data/warehouse` directory to see the created Delta tables.

### Configuration
Everything that changes between machines lives in `.env`:

- **Versions**: `AIRFLOW_VERSION`, `SPARK_VERSION`, `DELTA_VERSION` are passed to both images as build args.
  After changing them, run `docker compose build`. Keep `pyproject.toml` on the same Spark and Delta versions.
- **Spark resources**: `SPARK_WORKER_CORES`/`SPARK_WORKER_MEMORY` size the worker, and
  `SPARK_EXECUTOR_CORES`/`SPARK_EXECUTOR_MEMORY`/`SPARK_DRIVER_MEMORY` are used by every Spark task.
- **Secrets**: `AIRFLOW_SECRET_KEY`, `JUPYTER_TOKEN`, `KAGGLE_USERNAME`, `KAGGLE_KEY`.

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

## Adding a New Project

1.  **Create the folders**: `dags/<project>/` and `etl/<project>/` (`apis/`, `transformations/`, `utils/paths.py`).
2.  **Paths**: use `common.paths.table_path('silver', '<table>')` for Delta tables and build the raw folder from `common.paths.RAW_PATH`.
3.  **Spark steps**: create them with `common.airflow_tasks.spark_task(...)`, which applies the connection, the Delta settings and the resources from `.env`.
4.  **Writes**: prefer the helpers in `common/utils.py` (`safe_save_to_delta` with `replace_where`, `append_new`, `delta_upsert`) so reruns stay idempotent.
5.  **Restart Airflow**: new DAGs appear automatically. If you change files outside `dags`, restart the services:
    `docker compose restart airflow-scheduler airflow-webserver`

---

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
