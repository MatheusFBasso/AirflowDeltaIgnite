import sys

from common.DeltaSpark import DeltaSpark
from bronze import load_feed

if __name__ == '__main__':
    spark = DeltaSpark(app_name=f'Airflow | DivvyBikes | Bronze | {sys.argv[1:]}').initialize()
    load_feed(spark, sys.argv[1])
    spark.stop()
