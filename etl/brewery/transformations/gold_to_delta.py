from common.DeltaSpark import DeltaSpark
from common.paths import table_path
from common.utils import write_table
from gold import brewery_type_total

if __name__ == '__main__':
    spark = DeltaSpark(app_name='Airflow | Brewery | Gold').initialize()
    daily = spark.read.format('delta').load(table_path('silver', 'brewery_daily'))
    write_table(brewery_type_total(daily), table_path('gold', 'countries_brewery_type_num'), overwrite_schema=True)
    spark.stop()
