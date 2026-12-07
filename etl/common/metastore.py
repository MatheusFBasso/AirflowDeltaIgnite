"""Creates the Hive metastore of the Spark Connect server and the ops database; run by the metastore-init container.

1. The Postgres database "metastore" with Hive's own schema script (hive_schema/, from Apache Hive release 2.3.10,
   metastore/scripts/upgrade/postgres). The schema is created up front, as Hive's schematool does: letting the
   metastore add its tables on first use deadlocked the first CREATE TABLE on Postgres (the foreign key of the new
   TBL_PRIVS table waited for the open transaction that was inserting into TBLS).
2. The bronze, silver and gold databases, which the Declarative Pipelines need before their first run.
3. The Postgres database "ops", whose table extract_runs gets one row per extract run (common/extract.py). Run records
   are many small appends from tasks that run side by side: a job for Postgres, not for a Delta table.

relocate() moves the locations kept in the metastore, for the move of the warehouse to the object storage.
"""
import os
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession

from common.paths import SPARK_CONNECT

SCHEMA_FOLDER = Path(__file__).parent / 'hive_schema'
EXTRACT_RUNS = """CREATE TABLE IF NOT EXISTS extract_runs (
    source text NOT NULL,           -- divvy, brewery, ghibli, olist
    item text NOT NULL,             -- feed, endpoint or dataset
    dag_id text,
    task_id text,
    try_number int,                 -- above 1: Airflow ran the task again
    started_at timestamptz NOT NULL,
    seconds real NOT NULL,
    records int NOT NULL,           -- breweries, stations or bikes of a feed, items of an endpoint, CSV files
    requests int NOT NULL,
    retries int NOT NULL,           -- HTTP retries inside the task (429 and 5xx answers)
    bytes bigint NOT NULL,          -- raw JSON saved, or the Kaggle archive downloaded
    status text NOT NULL,           -- success or failed
    error text
)"""


def schema_sql(folder: Path = SCHEMA_FOLDER) -> str:
    """Hive's schema script with its psql include (\\i) inlined and a setting that recent Postgres no longer has."""
    txn = (folder / 'hive-txn-schema-2.3.0.postgres.sql').read_text()
    return ((folder / 'hive-schema-2.3.0.postgres.sql').read_text()
            .replace('\\i hive-txn-schema-2.3.0.postgres.sql;', txn)
            .replace('SET default_with_oids = false;', ''))


def create_database(name: str, **login) -> None:
    with psycopg.connect(dbname='airflow', autocommit=True, **login) as db:
        if not db.execute('SELECT 1 FROM pg_database WHERE datname = %s', [name]).fetchone():
            db.execute(f'CREATE DATABASE {name}')


def create_schema(host: str = 'postgres', user: str = 'airflow', password: str = '') -> bool:
    """Creates the metastore database and its tables if they are missing; returns True when it created them."""
    login = dict(host=host, user=user, password=password)
    create_database('metastore', **login)
    with psycopg.connect(dbname='metastore', **login) as db:  # one transaction: all tables or none
        if db.execute("""SELECT to_regclass('public."VERSION"')""").fetchone()[0]:
            return False
        db.execute(schema_sql())
    return True


def relocate(old: str, new: str, host: str = 'postgres', user: str = 'airflow', password: str = '') -> int:
    """
    Points the databases and tables kept under `old` to the same place under `new`, as Hive's
    `metatool -updateLocation` does: database and table locations, and the path Spark keeps in the table properties.
    Returns how many locations changed; a second run changes none.
    """
    moved, params = 0, {'old': old, 'new': new, 'rest': len(old) + 1}
    with psycopg.connect(dbname='metastore', host=host, user=user, password=password) as db:  # one transaction
        for table, column in [('DBS', 'DB_LOCATION_URI'), ('SDS', 'LOCATION'), ('SERDE_PARAMS', 'PARAM_VALUE')]:
            moved += db.execute(f'UPDATE "{table}" SET "{column}" = %(new)s::text || substr("{column}", %(rest)s) '
                                f'WHERE starts_with("{column}", %(old)s)', params).rowcount
    return moved


def create_ops(host: str = 'postgres', user: str = 'airflow', password: str = '') -> None:
    """Creates the ops database and its extract_runs table if they are missing."""
    login = dict(host=host, user=user, password=password)
    create_database('ops', **login)
    with psycopg.connect(dbname='ops', **login) as db:
        db.execute(EXTRACT_RUNS)


def main() -> None:
    created = create_schema(password=os.environ['POSTGRES_PASSWORD'])
    print('Metastore schema', 'created' if created else 'already there', flush=True)
    create_ops(password=os.environ['POSTGRES_PASSWORD'])
    print('Ops database ready', flush=True)
    spark = SparkSession.builder.remote(SPARK_CONNECT).getOrCreate()
    for layer in ('bronze', 'silver', 'gold'):
        spark.sql(f'CREATE DATABASE IF NOT EXISTS {layer}')
    print('Metastore databases:', [row[0] for row in spark.sql('SHOW DATABASES').collect()])
    spark.stop()


if __name__ == '__main__':
    main()
