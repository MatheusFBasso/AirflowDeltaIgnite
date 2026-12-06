import pendulum
from airflow.sdk import DAG, Param
from common.airflow_tasks import DEFAULT_ARGS, spark_task

# Manual DAG: Trigger -> set the tables -> the files appear in data/exports
with DAG(
    dag_id='ExportCsv',
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz='America/Sao_Paulo'),
    catchup=False,
    max_active_runs=1,
    description='Exports Delta tables to CSV files in data/exports, one file per table.',
    tags=['Export', 'CSV', 'Spark'],
    default_args=DEFAULT_ARGS,
    params={
        'tables': Param('gold', type='string',
                        description='Comma-separated layers or layer.table, e.g. gold or gold.brewery,silver.brewery'),
        'sep': Param(',', type='string', enum=[',', ';'], description='Separator (";" for Excel in pt-BR)'),
    },
) as dag:
    spark_task('export_csv', 'exports/to_csv.py', args=['{{ params.tables }}', '--sep', '{{ params.sep }}'],
               name='export-csv')
