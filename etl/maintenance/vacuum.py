"""
VACUUM every Delta table of the warehouse: deletes the data files that no table version of the last 7 days uses.

VACUUM normally commits VACUUM START/END entries to the table log. That would make this job a second writer next to
the pipelines (incident 3 in the README), so the logging is turned off and the job only deletes files. Files written by a job that is still running are recent, so the 7-day retention keeps them.
"""
from delta.tables import DeltaTable

from common.DeltaSpark import DeltaSpark
from common.paths import WAREHOUSE_PATH
from common.utils import delta_tables, log

RETENTION_HOURS = 168  # the Delta default (delta.deletedFileRetentionDuration = 7 days)


if __name__ == '__main__':
    spark = DeltaSpark(app_name='Airflow | Maintenance | VACUUM').initialize()
    spark.conf.set('spark.databricks.delta.vacuum.logging.enabled', 'false')
    for path in delta_tables(spark, f'{WAREHOUSE_PATH}/*.db/*'):
        DeltaTable.forPath(spark, path).vacuum(RETENTION_HOURS)
        log(f'VACUUM | {path} | OK')
    spark.stop()
