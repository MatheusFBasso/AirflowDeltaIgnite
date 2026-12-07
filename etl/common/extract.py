"""
HTTP and raw-file helpers for the extract tasks, and the record each extract leaves of its run.

An extract runs inside extract_run(): its requests, their retries and the files it saves are counted. At the end one
line in the task log sums the run up, success or failure, and one row goes to the table extract_runs of the Postgres
database "ops" (OPS_DATABASE_URL), which the Pipeline health dashboard in Superset reads.
"""
import json
import os
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from common.utils import log, logger

# Rate limits (429) and server errors (5xx) are retried inside the task, up to 4 times with growing waits (or what the
# server's Retry-After asks). Any other error fails the task, and Airflow's task retries start the extract again.
SESSION = requests.Session()
SESSION.mount('https://', HTTPAdapter(max_retries=Retry(total=4, backoff_factor=1,
                                                        status_forcelist=[429, 500, 502, 503, 504])))


@dataclass
class Run:
    """What one extract did: a row of ops.extract_runs."""
    source: str
    item: str
    records: int = 0
    requests: int = 0
    retries: int = 0
    bytes: int = 0
    status: str = 'running'
    error: str | None = None
    seconds: float = 0.0
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


_current: ContextVar[Run | None] = ContextVar('extract_run', default=None)


def get(url: str, timeout: int = 30, **kwargs) -> requests.Response:
    """GET with the retries of SESSION, counted in the running extract; fails on an error status."""
    response = SESSION.get(url, timeout=timeout, **kwargs)
    retried = getattr(response.raw.retries, 'history', ())
    if retried:
        causes = ', '.join(str(attempt.status or type(attempt.error).__name__) for attempt in retried)
        logger.warning(f'RETRY | {url} | {len(retried)} retries ({causes})')
    if run := _current.get():
        run.requests += 1
        run.retries += len(retried)
    response.raise_for_status()
    return response


def get_json(url: str, **params):
    return get(url, params=params or None).json()


def save_json(data, folder: str, name: str) -> str:
    """Writes data to <folder>/<name>.json, creating the folder, and returns the file path."""
    os.makedirs(folder, exist_ok=True)
    path = f'{folder}/{name}.json'
    with open(path, 'w', encoding='utf-8') as file:
        json.dump(data, file)
    if run := _current.get():
        run.bytes += os.path.getsize(path)
    return path


@contextmanager
def extract_run(source: str, item: str):
    """
    Counts the requests, retries and saved bytes of an extract, which sets run.records to what it brought:

        with extract_run('ghibli', 'films') as run:
            data = get_json(...)
            run.records = len(data)
    """
    run, start = Run(source, item), time.monotonic()
    token = _current.set(run)
    try:
        yield run
        run.status = 'success'
    except Exception as error:
        run.status, run.error = 'failed', f'{type(error).__name__}: {error}'[:1000]
        raise
    finally:
        _current.reset(token)
        run.seconds = round(time.monotonic() - start, 2)
        log(f'EXTRACT | {source} | {item} | {run.status} | {run.records:,} records | {run.requests} requests | '
            f'{run.retries} retries | {run.bytes / 2 ** 20:.1f} MB | {run.seconds} s')
        save_run(run)


def save_run(run: Run) -> None:
    """
    Appends the run to ops.extract_runs. Without OPS_DATABASE_URL (tests, a run outside Docker) the log line is the only
    record, and a database error is only logged: recording a run never fails the extract.
    """
    url = os.getenv('OPS_DATABASE_URL')
    if not url:
        return
    try:
        import psycopg  # in the Airflow image, not needed by the tests

        with psycopg.connect(url, connect_timeout=5) as db:
            db.execute('INSERT INTO extract_runs (source, item, dag_id, task_id, try_number, started_at, seconds, '
                       'records, requests, retries, bytes, status, error) '
                       'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)',
                       [run.source, run.item, os.getenv('AIRFLOW_CTX_DAG_ID'), os.getenv('AIRFLOW_CTX_TASK_ID'),
                        os.getenv('AIRFLOW_CTX_TRY_NUMBER'), run.started_at, run.seconds, run.records, run.requests,
                        run.retries, run.bytes, run.status, run.error])
    except Exception as error:
        logger.warning(f'EXTRACT | run not saved to ops.extract_runs: {error}')
