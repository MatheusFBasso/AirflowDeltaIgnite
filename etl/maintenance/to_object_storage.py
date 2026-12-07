"""
Moves the warehouse of 3.1 to the object storage of 3.2: copies each Delta table of data/warehouse (its log and the
data files of its current version) and the checkpoints of the Declarative Pipelines (data/pipelines) to the lakehouse
bucket, then points the Hive metastore at the copies. Pause the DAGs first, then:

    docker compose exec airflow-scheduler spark-submit /opt/airflow/etl/maintenance/to_object_storage.py
    docker compose restart spark-connect     # drops what the server cached about the old locations

Files that the current version of a table does not use stay behind: those of older versions (time travel) and the
leftovers of aborted writes, which can be truncated. Local files are read as they are on disk, without Hadoop's .crc
check, and stay in place: delete data/warehouse and data/pipelines once the DAGs run on the bucket. Running it again
is safe: Delta files never change once written, so a second copy writes the same files again.
"""
import logging
import os
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import SparkSession

from common.DeltaSpark import DeltaSpark
from common.metastore import relocate
from common.paths import BASE_PATH, WAREHOUSE_PATH
from common.utils import delta_tables, log

LOCAL_WAREHOUSE = f'{BASE_PATH}/data/warehouse'
LOCAL_PIPELINES = f'{BASE_PATH}/data/pipelines'
PIPELINES = 's3a://lakehouse/pipelines'  # storage of the pipeline specs, e.g. divvy_bikes/streaming/spark-pipeline.yml


def raw_local(spark: SparkSession):
    """Hadoop's local file system without its .crc checksums (a .crc left by an aborted write fails every read)."""
    return spark._jvm.org.apache.hadoop.fs.FileSystem.getLocal(spark._jsc.hadoopConfiguration()).getRaw()


def local_files(spark: SparkSession, folder: str) -> list[str]:
    """Every file under a local folder, without the hidden .crc files."""
    listing, files = raw_local(spark).listFiles(spark._jvm.org.apache.hadoop.fs.Path(folder), True), []
    while listing.hasNext():
        name = listing.next().getPath()
        if not (name.getName().startswith('.') and name.getName().endswith('.crc')):
            files.append(name.toString())
    return files


def copy_files(spark: SparkSession, files: list[str], source: str, target: str, threads: int = 16) -> int:
    """Copies local files under `source` to the same relative paths under `target`; returns how many."""
    jvm, conf, raw = spark._jvm, spark._jsc.hadoopConfiguration(), raw_local(spark)
    path, file_util = jvm.org.apache.hadoop.fs.Path, jvm.org.apache.hadoop.fs.FileUtil
    target_fs = path(target).getFileSystem(conf)
    prefix = raw.makeQualified(path(source)).toString()

    def copy(file: str) -> None:
        local = raw.makeQualified(path(file))
        file_util.copy(raw, local, target_fs, path(target + local.toString().removeprefix(prefix)), False, True, conf)

    with ThreadPoolExecutor(threads) as pool:
        list(pool.map(copy, files))
    return len(files)


if __name__ == '__main__':
    if not WAREHOUSE_PATH.startswith('s3a://'):
        raise SystemExit(f'WAREHOUSE_PATH is {WAREHOUSE_PATH}: run it in a container of the 3.2 docker-compose')
    logging.getLogger('py4j').setLevel(logging.WARNING)  # each copy thread logs its closing connection otherwise
    spark = DeltaSpark(app_name='Maintenance | Warehouse to object storage').initialize()
    for table in delta_tables(spark, f'{LOCAL_WAREHOUSE}/*.db/*'):
        name = '/'.join(table.split('/')[-2:])  # <layer>.db/<table>
        files = spark.read.format('delta').load(table).inputFiles() + local_files(spark, f'{table}/_delta_log')
        log(f'COPY | {name} | {copy_files(spark, files, table, f"{WAREHOUSE_PATH}/{name}")} files')
    if os.path.isdir(LOCAL_PIPELINES):
        files = local_files(spark, LOCAL_PIPELINES)
        log(f'COPY | pipelines | {copy_files(spark, files, LOCAL_PIPELINES, PIPELINES)} files')
    moved = relocate(f'file:{LOCAL_WAREHOUSE}', WAREHOUSE_PATH, password=os.environ['POSTGRES_PASSWORD'])
    log(f'METASTORE | {moved} locations now under {WAREHOUSE_PATH}')
    spark.stop()
