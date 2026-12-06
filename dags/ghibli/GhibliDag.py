import pendulum
from datetime import timedelta
from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import get_bash_command
from common.airflow_tasks import spark_task
from ghibli.apis.ghibli import GhibliAPI
from ghibli.utils.paths import raw_bronze as BRONZE_PATH_RAW_DATA

EXTRACTIONS = ['films', 'people', 'locations', 'species', 'vehicles']


with DAG(
    dag_id='GhibliDag',
    schedule='*/20 * * * *',
    max_active_tasks=2,
    start_date=pendulum.datetime(2024, 2, 10, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Ghibli DAG for multi-hop architecture in Spark Delta Tables.',
    tags=['Ghibli', 'DeltaTable', 'Spark'],
    params={
        'base_path': BRONZE_PATH_RAW_DATA,
        'file_pattern': 'extracted_at_*.json',
        'n_days': '7',
    },
    dagrun_timeout=timedelta(minutes=5.0),
) as dag:
    for extraction in EXTRACTIONS:
        with TaskGroup(group_id=extraction):
            pre_clean = BashOperator(
                task_id=f'pre_clean_{extraction}',
                bash_command=get_bash_command(path_name=extraction, is_post=False)
            )

            extract_task = PythonOperator(
                task_id=f'extract_{extraction}',
                python_callable=lambda endpoint: GhibliAPI(endpoint).initialize(),
                op_kwargs={'endpoint': extraction},
                max_active_tis_per_dag=1,
                retries=2,
                retry_delay=timedelta(minutes=1),
            )

            bronze_task = spark_task(f'bronze_{extraction}', 'ghibli/transformations/bronze_to_delta.py',
                                     args=[extraction], name=f'ghibli-bronze-{extraction}',
                                     num_executors=1, retries=4, retry_delay=timedelta(seconds=5))

            silver_task = spark_task(f'silver_{extraction}', 'ghibli/transformations/silver_to_delta.py',
                                     args=[extraction], name=f'ghibli-silver-{extraction}')

            pre_clean >> extract_task >> bronze_task >> silver_task
