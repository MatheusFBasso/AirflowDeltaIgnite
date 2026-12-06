import pendulum
from datetime import timedelta
from airflow.sdk import DAG, TaskGroup, chain
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import get_bash_command
from common.airflow_tasks import DEFAULT_ARGS, spark_task
from divvy_bikes.apis.divvy_bikes import extract
from divvy_bikes.utils.paths import raw_bronze as BRONZE_PATH_RAW_DATA

EXTRACTIONS = ['bike_status', 'station_status']


with DAG(
    dag_id='DivvyBikesDagStatus',
    schedule='*/20 * * * *',
    max_active_tasks=2,
    start_date=pendulum.datetime(2024, 2, 10, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Divvy Bikes DAG for multi-hop architecture in Spark Delta Tables.',
    tags=['DivvyBikes', 'DeltaTable', 'Spark', 'Status'],
    params={
        'base_path': BRONZE_PATH_RAW_DATA,
        'file_pattern': 'extracted_at_*',
        'n_days': '7',
    },
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(minutes=15),
) as dag:
    for extraction in EXTRACTIONS:
        with TaskGroup(group_id=extraction):
            pre_clean = BashOperator(
                task_id=f'pre_clean_{extraction}',
                bash_command=get_bash_command(path_name=extraction, is_post=False)
            )

            extract_task = PythonOperator(
                task_id=f'extract_{extraction}',
                python_callable=extract,
                op_kwargs={'feed': extraction},
                max_active_tis_per_dag=1,
            )

            bronze_task = spark_task(f'bronze_{extraction}', 'divvy_bikes/transformations/bronze_to_delta.py',
                                     args=[extraction], name=f'divvy-bronze-{extraction}')

            silver_task = spark_task(f'silver_{extraction}', 'divvy_bikes/transformations/silver_to_delta.py',
                                     args=[f'silver_{extraction}'], name=f'divvy-silver-{extraction}')

            gold_task = spark_task(f'gold_{extraction}', 'divvy_bikes/transformations/gold_to_delta.py',
                                   args=[f'gold_{extraction}'], name=f'divvy-gold-{extraction}')

            post_clean = BashOperator(
                task_id=f'post_clean_{extraction}',
                bash_command=get_bash_command(path_name=extraction, is_post=True)
            )

            tasks = [pre_clean, extract_task, bronze_task, silver_task, gold_task]
            if extraction == 'bike_status':
                # hourly vehicles per station, the long-term history of bike_status
                tasks.append(spark_task('gold_vehicle_availability', 'divvy_bikes/transformations/gold_to_delta.py',
                                        args=['gold_vehicle_availability'], name='divvy-gold-vehicle-availability'))
            chain(*tasks, post_clean)
