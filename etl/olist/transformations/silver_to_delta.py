import sys

from common.DeltaSpark import DeltaSpark
from silver import SCHEMAS, run

if __name__ == '__main__':
    if len(sys.argv) < 2 or sys.argv[1] not in SCHEMAS:
        raise ValueError(f'Argument 1 must be one of {list(SCHEMAS)}')
    spark = DeltaSpark(app_name=f'Airflow | Olist | Silver | {sys.argv[1:]}').initialize()
    run(spark, sys.argv[1])
    spark.stop()
