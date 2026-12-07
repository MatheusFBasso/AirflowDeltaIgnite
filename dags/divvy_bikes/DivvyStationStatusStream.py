import pendulum
from datetime import timedelta
from airflow.sdk import DAG
from common.airflow_tasks import DEFAULT_ARGS, pipeline_task

with DAG(
    dag_id='DivvyStationStatusStream',
    schedule='*/5 * * * *',
    start_date=pendulum.datetime(2026, 12, 1, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Divvy station status stream: new Kafka messages to bronze, gold views recomputed '
                '(Spark Declarative Pipeline on the Spark Connect server).',
    tags=['DivvyBikes', 'DeltaTable', 'Spark', 'Streaming'],
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(minutes=10),
) as dag:
    # divvy-producer publishes the feed to Kafka every minute; each run reads what arrived since the last one
    pipeline_task('run_pipeline', 'divvy_bikes/streaming/spark-pipeline.yml')
