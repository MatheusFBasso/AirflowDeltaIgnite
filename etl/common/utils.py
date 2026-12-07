import logging
import sys
from datetime import datetime
from typing import List, Optional
from zoneinfo import ZoneInfo

from delta.tables import DeltaTable
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max

logger = logging.getLogger('airflow_delta_ignite')
logger.setLevel(logging.INFO)
if not logging.getLogger().handlers:
    # spark-submit and notebooks have no logging setup. Inside Airflow tasks the root handlers send this to the task log.
    logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(message)s', stream=sys.stdout)


def log(message: str) -> None:
    logger.info(message)


def today() -> str:
    """Today's date (yyyy-MM-dd) in the DAGs' time zone."""
    return datetime.now(ZoneInfo('America/Sao_Paulo')).strftime('%Y-%m-%d')


def delta_tables(spark: SparkSession, pattern: str) -> List[str]:
    """
    Paths of the Delta tables (folders with a _delta_log) that match a glob, e.g. '<warehouse>/*.db/*'.

    Lists through Hadoop's FileSystem, so the same call works on the object storage (s3a://) and on a local folder.
    """
    logs = spark._jvm.org.apache.hadoop.fs.Path(f'{pattern}/_delta_log')
    fs = logs.getFileSystem(spark._jsc.hadoopConfiguration())
    return sorted(status.getPath().getParent().toString() for status in fs.globStatus(logs) or [])


def latest_rows(df: SparkDataFrame, column: str) -> SparkDataFrame:
    """Rows with the highest value of `column`, e.g. the latest snapshot or the latest load."""
    return df.filter(col(column) == df.agg(max(column)).first()[0])


def raise_if_empty(df: SparkDataFrame, message: str = 'No Data') -> None:
    """
    Raises ValueError when the DataFrame has no rows.

    Uses count() on purpose: isEmpty() lets Spark read a single nested field, and when that field is missing in
    some files (e.g. a table schema that gained fields after older files were written) the whole
    array is read as null and isEmpty() returns True for a DataFrame that has rows.
    """
    if df.count() == 0:
        raise ValueError(message)


def write_table(df: SparkDataFrame, path: str, mode: str = 'overwrite', partition_by: Optional[str] = None,
                replace_where: Optional[str] = None, merge_schema: bool = False,
                overwrite_schema: bool = False) -> None:
    """
    Writes a DataFrame to a Delta table.

    replace_where: with mode='overwrite', replaces only the rows that match it (e.g. today's partition) and keeps the
        rest of the table. It is ignored while the table does not exist yet.
    overwrite_schema: with mode='overwrite', the table takes the DataFrame's schema (column types can change).
    """
    writer = df.write.format('delta').mode(mode)
    if partition_by:
        writer = writer.partitionBy(partition_by)
    if merge_schema:
        writer = writer.option('mergeSchema', 'true')
    if overwrite_schema:
        writer = writer.option('overwriteSchema', 'true')
    if replace_where and DeltaTable.isDeltaTable(df.sparkSession, path):
        writer = writer.option('replaceWhere', replace_where)
    writer.save(path)
    log(f'WRITE | {path} | {mode}' + (f' | {replace_where}' if replace_where else ''))


def append_new(spark: SparkSession, df: SparkDataFrame, path: str, keys: List[str]) -> None:
    """Appends only the rows whose keys are not in the table yet, so re-running a load does not duplicate data."""
    _merge(spark, df, path, keys, update=False)


def upsert(spark: SparkSession, df: SparkDataFrame, path: str, keys: List[str]) -> None:
    """Updates the rows whose keys are in the table and inserts the others."""
    _merge(spark, df, path, keys, update=True)


def _merge(spark: SparkSession, df: SparkDataFrame, path: str, keys: List[str], update: bool) -> None:
    # MERGE fails when two source rows match the same target row, so keep one row per key
    df = df.dropDuplicates(keys)
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format('delta').save(path)
        log(f'CREATED | {path}')
        return
    merge = (DeltaTable.forPath(spark, path).alias('as_is')
             .merge(df.alias('as_now'), ' AND '.join(f'as_is.{key} <=> as_now.{key}' for key in keys)))
    if update:
        merge = merge.whenMatchedUpdateAll()
    merge.whenNotMatchedInsertAll().execute()
    log(f'MERGE | {path} | keys {keys}')


def get_bash_command(path_name: str, is_post: bool = False) -> str:
    prefix = "postclean" if is_post else "bkp"
    return """# Retrieve parameters

                path="{{ params.base_path }}""" + path_name + """"
                file_pattern="{{ params.file_pattern }}"
                n_days="{{ params.n_days }}"

                # Create path if it doesn't exist
                mkdir -p "${path}"

                # Generate timestamp (YYYY_MM_DD_HH_MM_SS)
                timestamp=$(date +%Y_%m_%d_%H_%M_%S)

                # Create bkp subfolder if it doesn't exist
                bkp_dir="${path}/bkp"
                mkdir -p "${bkp_dir}"

                # Debug: List files in path
                echo "Files in ${path}:"
                ls -l "${path}" || echo "No files found or path error"

                # Count matching files
                moved_count=$(find "${path}" -maxdepth 1 -type f -name "${file_pattern}" | wc -l)

                # Move all matching files to bkp, prepending timestamp and prefix to filename
                find "${path}" -maxdepth 1 -type f -name "${file_pattern}" -exec sh -c '
                    base=$(basename "$0")
                    mv "$0" "${1}/${2}_""" + prefix + """_${base}"
                ' {} "${bkp_dir}" "${timestamp}" \\;

                # Log moved files
                if [ ${moved_count} -gt 0 ]; then
                    echo "${moved_count} files moved to ${bkp_dir} successfully."
                else
                    echo "No files matching ${file_pattern} found to move."
                fi

                # ---------------------------------------------------------
                # UPDATE: Delete files in bkp based on FILENAME Date
                # ---------------------------------------------------------

                # 1. Calculate cutoff date string (YYYY_MM_DD)
                cutoff_date=$(date -d "-${n_days} days" +%Y_%m_%d)

                # 2. Find and Filter
                # We capture the list of files to delete in a variable first
                files_to_delete=$(find "${bkp_dir}/" -maxdepth 1 -type f | awk -v limit="${cutoff_date}" -F/ '{
                    filename = $NF
                    # Extract the first 10 chars (YYYY_MM_DD)
                    file_date = substr(filename, 1, 10)

                    # Check if file matches date pattern AND is alphabetically lower (older) than limit
                    if (file_date ~ /^[0-9]{4}_[0-9]{2}_[0-9]{2}$/ && file_date < limit) {
                        print $0
                    }
                }')

                # 3. Delete and Log
                if [ -n "$files_to_delete" ]; then
                    # Count the files in the variable
                    deleted_count=$(echo "$files_to_delete" | wc -l)

                    # Delete the files listed in the variable
                    echo "$files_to_delete" | xargs rm -f

                    echo "${deleted_count} files older than ${n_days} days (cutoff: ${cutoff_date}) deleted successfully from ${bkp_dir}/."
                else
                    echo "No files older than ${n_days} days (cutoff: ${cutoff_date}) found in ${bkp_dir}/."
                fi
            """