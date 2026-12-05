from common.DeltaSpark import DeltaSpark
from bronze import Bronze

if __name__ == "__main__":
    Bronze(spark=DeltaSpark(app_name='Airflow | Olist | Bronze').initialize()).process_files()