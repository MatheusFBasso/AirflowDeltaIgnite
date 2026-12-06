"""
VACUUM every Delta table of the warehouse: deletes the data files that no table version of the last 7 days uses.

VACUUM normally commits VACUUM START/END entries to the table log. On the local file system that would make this job
a second writer next to the pipelines (incident 3 in the README), so the logging is turned off and the job only
deletes files. Files written by a job that is still running are recent, so the 7-day retention keeps them.
"""
from glob import glob

from delta.tables import DeltaTable

from common.DeltaSpark import DeltaSpark
from common.paths import WAREHOUSE_PATH
from common.utils import log

RETENTION_HOURS = 168  # the Delta default (delta.deletedFileRetentionDuration = 7 days)


def delta_tables(warehouse: str = WAREHOUSE_PATH) -> list[str]:
    """Paths of the Delta tables in the warehouse: <warehouse>/<layer>.db/<table> with a _delta_log folder."""
    return sorted(log.removesuffix('/_delta_log') for log in glob(f'{warehouse}/*.db/*/_delta_log'))


if __name__ == '__main__':
    spark = DeltaSpark(app_name='Airflow | Maintenance | VACUUM').initialize()
    spark.conf.set('spark.databricks.delta.vacuum.logging.enabled', 'false')
    for path in delta_tables():
        DeltaTable.forPath(spark, path).vacuum(RETENTION_HOURS)
        log(f'VACUUM | {path} | OK')
    spark.stop()
