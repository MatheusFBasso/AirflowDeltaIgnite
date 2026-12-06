import pendulum
from datetime import timedelta
from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from common.utils import get_bash_command
from common.airflow_tasks import spark_task
from olist.api.kaggle_olist import KaggleDatasetDownloader
from olist.utils.paths import raw_bronze as BRONZE_PATH_RAW_DATA

SILVER_TABLES = ['olist_customers_dataset', 'olist_geolocation_dataset', 'olist_order_items_dataset',
                 'olist_order_payments_dataset', 'olist_order_reviews_dataset', 'olist_orders_dataset',
                 'olist_products_dataset', 'olist_sellers_dataset', 'olist_product_category_name_translation']
GOLD_TABLES = ['delivery_time_table', 'sellers_performance']


with DAG(
    dag_id='OlistDag',
    schedule='0 9 * * *',
    max_active_tasks=2,
    start_date=pendulum.datetime(2024, 2, 10, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Olist DAG for multi-hop architecture in Spark Delta Tables.',
    tags=['Olist', 'Spark', 'DeltaTable'],
    params={
        'base_path': BRONZE_PATH_RAW_DATA,
        'file_pattern': '*.csv',
        'n_days': '0',
    },
    dagrun_timeout=timedelta(minutes=5.0),
) as dag:
    pre_clean = BashOperator(
        task_id='pre_clean_olist_raw_data',
        bash_command=get_bash_command(path_name='', is_post=False)
    )

    pos_clean = BashOperator(
        task_id='pos_clean_olist_raw_data',
        bash_command=get_bash_command(path_name='', is_post=True)
    )

    with TaskGroup(group_id='raw_to_bronze') as tgb:
        extract_task = PythonOperator(
            task_id='extract_olist_raw_data',
            python_callable=lambda: KaggleDatasetDownloader().download_dataset(
                owner_slug='olistbr', dataset_slug='brazilian-ecommerce', extract_dir=BRONZE_PATH_RAW_DATA),
            max_active_tis_per_dag=1,
        )

        bronze_task = spark_task('raw_to_bronze', 'olist/transformations/bronze_to_delta.py',
                                 args=['olist_bronze'], name='olist-bronze-data')

        extract_task >> bronze_task

    with TaskGroup(group_id='bronze_to_silver') as tgs:
        for table in SILVER_TABLES:
            spark_task(f'silver_{table}', 'olist/transformations/silver_to_delta.py',
                       args=[table], name=f'olist-silver-{table}')

    with TaskGroup(group_id='silver_to_gold') as tgg:
        for table in GOLD_TABLES:
            spark_task(f'gold_{table}', 'olist/transformations/gold_to_delta.py',
                       args=[table], name=f'olist-gold-{table}')

    tgb >> pos_clean
    pre_clean >> tgb >> tgs >> tgg
