from common.DeltaSpark import DeltaSpark
from silver import run

if __name__ == '__main__':
    spark = DeltaSpark(app_name='Airflow | Brewery | Silver').initialize()
    run(spark)
    spark.stop()
