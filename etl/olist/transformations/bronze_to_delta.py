from bronze import load_csvs
from common.DeltaSpark import DeltaSpark

if __name__ == '__main__':
    spark = DeltaSpark(app_name='Airflow | Olist | Bronze').initialize()
    load_csvs(spark)
    spark.stop()
