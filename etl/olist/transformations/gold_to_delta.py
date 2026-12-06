import sys

from common.DeltaSpark import DeltaSpark
from common.paths import table_path
from common.utils import write_table
from gold import delivery_time_table, sellers_performance

if __name__ == '__main__':
    if len(sys.argv) < 2 or sys.argv[1] not in ('delivery_time_table', 'sellers_performance'):
        raise ValueError('Argument 1 must be delivery_time_table or sellers_performance')
    spark = DeltaSpark(app_name=f'Airflow | Olist | Gold | {sys.argv[1]} |').initialize()
    silver = lambda table: spark.read.format('delta').load(table_path('silver', f'olist_{table}'))  # noqa: E731

    if sys.argv[1] == 'delivery_time_table':
        df = delivery_time_table(silver('orders_dataset'))
    else:
        df = sellers_performance(silver('orders_dataset'), silver('order_items_dataset'), silver('sellers_dataset'))
    # the whole table is replaced on every run; overwrite_schema lets the columns change
    write_table(df, table_path('gold', f'olist_{sys.argv[1]}'), overwrite_schema=True)
    spark.stop()
