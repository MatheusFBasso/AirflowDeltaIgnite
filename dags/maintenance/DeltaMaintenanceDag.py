import pendulum
from datetime import timedelta
from airflow.sdk import DAG
from common.airflow_tasks import DEFAULT_ARGS, spark_task

# Compaction is not here: it runs inside each writing job (auto compaction), so a table never has two writers.
with DAG(
    dag_id='DeltaMaintenance',
    schedule='0 4 * * *',
    start_date=pendulum.datetime(2026, 12, 1, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='VACUUM of every Delta table: deletes files older than 7 days that no table version uses.',
    tags=['Maintenance', 'DeltaTable', 'Spark'],
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(minutes=30),
) as dag:
    spark_task('vacuum', 'maintenance/vacuum.py', args=[], name='delta-vacuum')
