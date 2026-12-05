from common.DeltaSpark import DeltaSpark
from gold import Gold

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        raise ValueError('Argument 1 is required')
    args = sys.argv[1]

    if not callable(getattr(Gold, args, None)):
        raise ValueError(f"Argument '{args}' is not a valid function!")

    getattr(Gold(spark=DeltaSpark(app_name=f'Airflow | DivvyBikes | Gold |{args}|').initialize()), args)()