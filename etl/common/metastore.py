"""Creates the Hive metastore of the Spark Connect server; run once by the metastore-init container.

1. The Postgres database "metastore" with Hive's own schema script (hive_schema/, from Apache Hive release 2.3.10,
   metastore/scripts/upgrade/postgres). The schema is created up front, as Hive's schematool does: letting the
   metastore add its tables on first use deadlocked the first CREATE TABLE on Postgres (the foreign key of the new
   TBL_PRIVS table waited for the open transaction that was inserting into TBLS).
2. The bronze, silver and gold databases, which the Declarative Pipelines need before their first run.
"""
import os
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession

SPARK_CONNECT = os.getenv('SPARK_CONNECT', 'sc://spark-connect:15002')
SCHEMA_FOLDER = Path(__file__).parent / 'hive_schema'


def schema_sql(folder: Path = SCHEMA_FOLDER) -> str:
    """Hive's schema script with its psql include (\\i) inlined and a setting that recent Postgres no longer has."""
    txn = (folder / 'hive-txn-schema-2.3.0.postgres.sql').read_text()
    return ((folder / 'hive-schema-2.3.0.postgres.sql').read_text()
            .replace('\\i hive-txn-schema-2.3.0.postgres.sql;', txn)
            .replace('SET default_with_oids = false;', ''))


def create_schema(host: str = 'postgres', user: str = 'airflow', password: str = '') -> bool:
    """Creates the metastore database and its tables if they are missing; returns True when it created them."""
    login = dict(host=host, user=user, password=password)
    with psycopg.connect(dbname='airflow', autocommit=True, **login) as db:
        if not db.execute('SELECT 1 FROM pg_database WHERE datname = %s', ['metastore']).fetchone():
            db.execute('CREATE DATABASE metastore')
    with psycopg.connect(dbname='metastore', **login) as db:  # one transaction: all tables or none
        if db.execute("""SELECT to_regclass('public."VERSION"')""").fetchone()[0]:
            return False
        db.execute(schema_sql())
    return True


def main() -> None:
    created = create_schema(password=os.environ['POSTGRES_PASSWORD'])
    print('Metastore schema', 'created' if created else 'already there', flush=True)
    spark = SparkSession.builder.remote(SPARK_CONNECT).getOrCreate()
    for layer in ('bronze', 'silver', 'gold'):
        spark.sql(f'CREATE DATABASE IF NOT EXISTS {layer}')
    print('Metastore databases:', [row[0] for row in spark.sql('SHOW DATABASES').collect()])
    spark.stop()


if __name__ == '__main__':
    main()
