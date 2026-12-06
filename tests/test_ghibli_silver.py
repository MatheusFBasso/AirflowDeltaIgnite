from ghibli.transformations.silver import entities

BRONZE = 'last_updated double, last_updated_ts timestamp, data array<struct<id: string, title: string>>'


def test_entities_keeps_the_latest_snapshot_and_drops_rows_without_id(spark):
    df = spark.createDataFrame([(1.0, None, [('f1', 'Old title')]),
                                (2.0, None, [('f1', 'Spirited Away'), (None, 'no id'), ('f2', 'Totoro')])], BRONZE) \
        .selectExpr('last_updated', 'CAST(last_updated AS TIMESTAMP) AS last_updated_ts', 'data')

    rows = entities(df, ['id', 'title'])

    assert rows.columns == ['last_updated', 'last_updated_ts', 'id', 'title', 'processed_at']
    assert sorted((r.id, r.title) for r in rows.collect()) == [('f1', 'Spirited Away'), ('f2', 'Totoro')]
