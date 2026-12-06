from pyspark.sql.functions import spark_partition_id

from benchmarks.small_files import SNAPSHOT_SECONDS, metric_total, snapshots


def test_snapshots_writes_one_file_per_snapshot(spark):
    df = snapshots(spark, first=0, count=3, stations=5)

    assert df.count() == 15
    assert df.rdd.getNumPartitions() == 3
    # each partition (one output file) holds a single snapshot, like one append of the pipeline
    assert df.select(spark_partition_id(), 'last_updated').distinct().count() == 3
    times = sorted(row.last_updated for row in df.select('last_updated').distinct().collect())
    assert times[1] - times[0] == SNAPSHOT_SECONDS
    # the same data for every layout
    assert sorted(df.collect()) == sorted(snapshots(spark, 0, 3, 5).collect())


def test_metric_total_reads_plain_and_aggregated_values():
    assert metric_total('4,320') == '4,320'
    assert metric_total('total (min, med, max)\n210.3 MiB (1.0 MiB, 2.0 MiB, 3.0 MiB)') == '210.3 MiB'
