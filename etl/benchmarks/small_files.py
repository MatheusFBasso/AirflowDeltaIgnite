"""
Small files benchmark: what the 20-minute appends of the Divvy pipeline do to a Delta table, and what OPTIMIZE,
Z-order and liquid clustering give back.

The data imitates silver.divvy_station_status: one row per station every 20 minutes, written as one small file per
snapshot, the file layout that the pipeline's appends leave behind. The same data is written four times:

    small_files  as appended, no maintenance
    compacted    OPTIMIZE (bin-packing)
    zorder       OPTIMIZE ZORDER BY (station_id)
    liquid       CLUSTER BY (station_id), then OPTIMIZE

Each layout answers the same three queries, then append_new (the pipeline's insert-only MERGE) adds new snapshots.

Run it in the scheduler container with the resources of the pipeline tasks:

    docker compose exec airflow-scheduler bash -c 'spark-submit \
      --total-executor-cores $SPARK_EXECUTOR_CORES --executor-cores $SPARK_EXECUTOR_CORES \
      --executor-memory $SPARK_EXECUTOR_MEMORY --driver-memory $SPARK_DRIVER_MEMORY \
      /opt/airflow/etl/benchmarks/small_files.py'

Results go to data/benchmark/results.json. The tables in data/benchmark/<layout> are rewritten on every run.
OPTIMIZE writes 8 MB files (--target-file-mb) instead of Delta's 1 GB, so the ~60 MB compacted table spans several
files and data skipping has something to skip, as a much larger table would at the default size.
"""
import argparse
import hashlib
import json
import os
import shutil
from statistics import median
from time import perf_counter, sleep
from urllib.request import ProxyHandler, build_opener

from delta.tables import DeltaTable
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, explode, lit, md5, pmod, sequence, to_date, xxhash64

from common.DeltaSpark import DeltaSpark
from common.paths import BASE_PATH
from common.utils import log, append_new

SNAPSHOT_SECONDS = 20 * 60
START = 1767225600  # 2026-01-01 00:00 UTC
LAYOUTS = {
    'small_files': None,
    'compacted': 'OPTIMIZE delta.`{path}`',
    'zorder': 'OPTIMIZE delta.`{path}` ZORDER BY (station_id)',
    'liquid': 'OPTIMIZE delta.`{path}`',
}
UNITS = {'B': 1, 'KiB': 2 ** 10, 'MiB': 2 ** 20, 'GiB': 2 ** 30, 'TiB': 2 ** 40}


def snapshots(spark: SparkSession, first: int, count: int, stations: int) -> SparkDataFrame:
    """`count` snapshots of every station, from snapshot number `first`. One Spark partition, so one file, per snapshot."""
    return (
        spark.range(first, first + count, 1, count)
        .select(col('id').alias('snap'), explode(sequence(lit(0), lit(stations - 1))).alias('s'))
        .select(
            md5(col('s').cast('string')).alias('station_id'),
            pmod(xxhash64('snap', 's'), lit(30)).alias('num_bikes_available'),
            pmod(xxhash64('s', 'snap'), lit(10)).alias('num_ebikes_available'),
            pmod(xxhash64('snap', 's', lit('docks')), lit(30)).alias('num_docks_available'),
            (pmod(xxhash64('snap', 's', lit('renting')), lit(50)) > 0).cast('long').alias('is_renting'),
            (lit(START) + col('snap') * SNAPSHOT_SECONDS - pmod(xxhash64('s', 'snap'), lit(600))).alias('last_reported'),
            (lit(START) + col('snap') * SNAPSHOT_SECONDS).alias('last_updated'),
        )
        .withColumn('last_updated_ts', col('last_updated').cast('timestamp'))
    )


def timed(action) -> float:
    start = perf_counter()
    action()
    return round(perf_counter() - start, 2)


def metric_total(value: str) -> str:
    """'4,320' -> '4,320' and 'total (min, med, max)\\n210.3 MiB (...)' -> '210.3 MiB'."""
    return value.strip().split('\n')[-1].split(' (')[0]


def files_read(spark: SparkSession, label: str) -> dict:
    """Files and MB read by the scans of the SQL executions tagged `label`, from the Spark UI REST API."""
    sc = spark.sparkContext
    if not sc.uiWebUrl:
        return {}
    url = f'{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=false&length=100000'
    opener = build_opener(ProxyHandler({}))  # the driver's own UI, never through a proxy
    for _ in range(20):
        executions = [e for e in json.load(opener.open(url)) if e['description'] == label]
        if executions and all(e['status'] != 'RUNNING' for e in executions):
            break
        sleep(0.5)
    metrics = [m for e in executions for n in e['nodes'] if n['nodeName'].startswith('Scan') for m in n['metrics']]
    files = sum(int(metric_total(m['value']).replace(',', '')) for m in metrics if m['name'] == 'number of files read')
    size = 0
    for m in metrics:
        if m['name'] == 'size of files read':
            number, unit = metric_total(m['value']).split()
            size += float(number.replace(',', '')) * UNITS[unit]
    return {'files_read': files, 'mb_read': round(size / 2 ** 20, 1)}


def run_query(spark: SparkSession, df: SparkDataFrame, label: str, runs: int) -> dict:
    """Median time of `runs` executions (noop sink, so nothing is collected), and the files read by the last one."""
    seconds = []
    for run in range(runs):
        spark.sparkContext.setJobDescription(f'{label}#{run}')
        seconds.append(timed(lambda: df.write.format('noop').mode('overwrite').save()))
    spark.sparkContext.setJobDescription(None)
    return {'seconds': round(median(seconds), 2), 'runs': seconds, **files_read(spark, f'{label}#{runs - 1}')}


def detail(spark: SparkSession, path: str) -> dict:
    row = spark.sql(f'DESCRIBE DETAIL delta.`{path}`').first()
    return {'files': row.numFiles, 'mb': round(row.sizeInBytes / 2 ** 20, 1)}


def benchmark_layout(spark: SparkSession, layout: str, path: str, count: int, stations: int, runs: int) -> dict:
    if os.path.exists(path):
        shutil.rmtree(path)  # fails loudly: appending to a leftover table would double the data
    data = snapshots(spark, 0, count, stations)
    if layout == 'liquid':
        DeltaTable.create(spark).location(path).addColumns(data.schema).clusterBy('station_id').execute()
    result = {'write_seconds': timed(lambda: data.write.format('delta').mode('append').save(path)),
              'before_optimize': detail(spark, path), 'optimize_seconds': None}
    if LAYOUTS[layout]:
        result['optimize_seconds'] = timed(lambda: spark.sql(LAYOUTS[layout].format(path=path)))
    result['table'] = detail(spark, path)

    table = spark.read.format('delta').load(path)
    station = hashlib.md5(str(stations // 2).encode()).hexdigest()
    last_day = START + (count - 24 * 3600 // SNAPSHOT_SECONDS) * SNAPSHOT_SECONDS
    queries = {
        'daily_avg_all_stations': table.groupBy('station_id', to_date('last_updated_ts').alias('day'))
                                       .agg(avg('num_bikes_available')),
        'one_station_history': table.filter(col('station_id') == station),
        'last_24_hours': table.filter(col('last_updated') >= last_day),
    }
    result['queries'] = {name: run_query(spark, df, f'{layout}:{name}', runs) for name, df in queries.items()}

    # The pipeline's write: append_new MERGE of one new snapshot, a different one on each run
    merges = [timed(lambda: append_new(spark, snapshots(spark, count + run, 1, stations), path,
                                       keys=['station_id', 'last_updated']))
              for run in range(runs)]
    result['append_new'] = {'seconds': round(median(merges), 2), 'runs': merges}
    return result


def print_table(results: dict) -> None:
    names = list(next(iter(results['layouts'].values()))['queries'])
    print('| layout | files | MB | optimize s | ' + ' | '.join(f'{n} s (files)' for n in names) + ' | append_new s |')
    print('|---' * (5 + len(names)) + '|')
    for layout, r in results['layouts'].items():
        queries = ' | '.join(f"{r['queries'][n]['seconds']} ({r['queries'][n].get('files_read', '?')})" for n in names)
        print(f"| {layout} | {r['table']['files']} | {r['table']['mb']} | {r['optimize_seconds'] or '-'} | {queries} "
              f"| {r['append_new']['seconds']} |")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Delta small files benchmark')
    parser.add_argument('--days', type=int, default=60, help='days of 20-minute snapshots')
    parser.add_argument('--stations', type=int, default=2085, help='stations per snapshot')
    parser.add_argument('--runs', type=int, default=3, help='runs per measurement, the median is kept')
    parser.add_argument('--target-file-mb', type=int, default=8, help='OPTIMIZE target file size (Delta default 1024)')
    parser.add_argument('--layouts', default=','.join(LAYOUTS), help='comma separated subset of the layouts')
    parser.add_argument('--out', default=f'{BASE_PATH}/data/benchmark')
    args = parser.parse_args()

    spark = DeltaSpark(app_name='Benchmark small files').initialize()
    spark.conf.set('spark.databricks.delta.optimize.maxFileSize', str(args.target_file_mb * 2 ** 20))
    spark.conf.set('spark.databricks.delta.autoCompact.enabled', 'false')  # small_files must stay small
    sc = spark.sparkContext
    count = args.days * 24 * 3600 // SNAPSHOT_SECONDS

    results = {
        'params': vars(args) | {'snapshots': count, 'rows': count * args.stations},
        'spark': {'version': spark.version, 'master': sc.master, 'default_parallelism': sc.defaultParallelism,
                  'executor_cores': sc.getConf().get('spark.executor.cores'),
                  'executor_memory': sc.getConf().get('spark.executor.memory')},
        'layouts': {},
    }
    for layout in args.layouts.split(','):
        log(f'{layout} | {count} snapshots x {args.stations} stations')
        results['layouts'][layout] = benchmark_layout(spark, layout, f'{args.out}/{layout}', count, args.stations,
                                                      args.runs)
        log(f'{layout} | {json.dumps(results["layouts"][layout])}')

    with open(f'{args.out}/results.json', 'w') as file:
        json.dump(results, file, indent=2)
    print_table(results)
    spark.stop()
