import pendulum
from datetime import timedelta
from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import get_bash_command
from common.airflow_tasks import spark_task
from brewery.apis.brewery_api import BreweryAPI
from brewery.utils.paths import raw_bronze as BRONZE_PATH_RAW_DATA


with DAG(
    dag_id='BreweryDag',
    schedule='*/20 * * * *',
    max_active_tasks=2,
    start_date=pendulum.datetime(2024, 2, 10, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Brewery DAG for multi-hop architecture in Spark Delta Tables.',
    tags=['Brewery', 'DeltaTable', 'Spark'],
    params={
        'base_path': BRONZE_PATH_RAW_DATA,
        'file_pattern': 'PART_*.json',
        'n_days': '1',
    },
    dagrun_timeout=timedelta(minutes=5.0),
) as dag:
    with TaskGroup(group_id='brewery'):
        pre_clean = BashOperator(
            task_id='pre_clean_brewery',
            bash_command=get_bash_command(path_name='', is_post=False)
        )

        extract_task = PythonOperator(
            task_id='extract_brewery',
            python_callable=lambda: BreweryAPI().extract_data(),
            max_active_tis_per_dag=1,
            retries=2,
            retry_delay=timedelta(minutes=1),
        )

        silver_task = spark_task('silver_brewery', 'brewery/transformations/silver_to_delta.py',
                                 args=['silver_brewery'], name='brewery-silver-brewery')

        gold_task = spark_task('gold_brewery', 'brewery/transformations/gold_to_delta.py',
                               args=['gold_brewery'], name='brewery-gold-brewery')

        pos_clean = BashOperator(
            task_id='pos_clean_brewery',
            bash_command=get_bash_command(path_name='', is_post=True)
        )

        pre_clean >> extract_task >> silver_task >> gold_task >> pos_clean
