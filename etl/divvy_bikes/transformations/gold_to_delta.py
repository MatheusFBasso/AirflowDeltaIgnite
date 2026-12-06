import sys

from common.DeltaSpark import DeltaSpark
from gold import TABLES, publish, publish_availability

if __name__ == '__main__':
    if len(sys.argv) < 2 or sys.argv[1] not in [*TABLES, 'gold_vehicle_availability']:
        raise ValueError(f'Argument 1 must be one of {[*TABLES, "gold_vehicle_availability"]}')
    spark = DeltaSpark(app_name=f'Airflow | DivvyBikes | Gold | {sys.argv[1]} |').initialize()
    if sys.argv[1] == 'gold_vehicle_availability':
        publish_availability(spark)
    else:
        publish(spark, *TABLES[sys.argv[1]])
    spark.stop()
