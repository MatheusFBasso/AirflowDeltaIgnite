import sys

from common.DeltaSpark import DeltaSpark
from bronze import load_endpoint

if __name__ == '__main__':
    spark = DeltaSpark(app_name=f'Airflow | Ghibli | Bronze | {sys.argv[1:]}').initialize()
    load_endpoint(spark, sys.argv[1])
    spark.stop()
