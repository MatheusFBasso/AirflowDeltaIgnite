import pendulum
from datetime import timedelta
from airflow.sdk import DAG, chain
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import get_bash_command
from common.airflow_tasks import DEFAULT_ARGS, spark_task
from divvy_bikes.apis.divvy_bikes import extract
from divvy_bikes.utils.paths import raw_bronze as BRONZE_PATH_RAW_DATA

# Station status left this DAG for the stream (DivvyStationStatusStream); its batch tables are kept as history
FEED = 'bike_status'


with DAG(
    dag_id='DivvyBikesDagStatus',
    schedule='*/20 * * * *',
    start_date=pendulum.datetime(2024, 2, 10, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Divvy bike status: e-bikes and scooters available, multi-hop in Spark Delta tables.',
    tags=['DivvyBikes', 'DeltaTable', 'Spark', 'Status'],
    params={
        'base_path': BRONZE_PATH_RAW_DATA,
        'file_pattern': 'extracted_at_*',
        'n_days': '7',
    },
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(minutes=15),
) as dag:
    chain(
        BashOperator(task_id=f'pre_clean_{FEED}', bash_command=get_bash_command(path_name=FEED, is_post=False)),
        PythonOperator(task_id=f'extract_{FEED}', python_callable=extract, op_kwargs={'feed': FEED}),
        spark_task(f'bronze_{FEED}', 'divvy_bikes/transformations/bronze_to_delta.py', args=[FEED],
                   name=f'divvy-bronze-{FEED}'),
        spark_task(f'silver_{FEED}', 'divvy_bikes/transformations/silver_to_delta.py', args=[f'silver_{FEED}'],
                   name=f'divvy-silver-{FEED}'),
        spark_task(f'gold_{FEED}', 'divvy_bikes/transformations/gold_to_delta.py', args=[f'gold_{FEED}'],
                   name=f'divvy-gold-{FEED}'),
        # hourly vehicles per station, the long-term history of bike_status
        spark_task('gold_vehicle_availability', 'divvy_bikes/transformations/gold_to_delta.py',
                   args=['gold_vehicle_availability'], name='divvy-gold-vehicle-availability'),
        BashOperator(task_id=f'post_clean_{FEED}', bash_command=get_bash_command(path_name=FEED, is_post=True)),
    )
