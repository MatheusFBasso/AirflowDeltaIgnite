import pytest

from brewery.transformations.silver import RAW_SCHEMA as SCHEMA
from brewery.transformations.silver import transform

COLUMNS = SCHEMA.fieldNames()


def brewery(**values):
    row = dict.fromkeys(COLUMNS)
    row.update(values)
    return tuple(row[c] for c in COLUMNS)


def test_transform_keeps_longitude_and_cleans_text(spark):
    df = spark.createDataFrame([
        brewery(id='1', name='  my   brewery ', brewery_type=' Micro ', city='san  diego',
                country='united states', latitude='32,7157', longitude='-117.1611', address_1='Main St'),
        brewery(id='2', latitude='95', longitude='-190'),
    ], SCHEMA)

    rows = {r.id: r for r in transform(df).collect()}

    assert rows['1'].latitude == 32.7157
    assert rows['1'].longitude == -117.1611
    assert rows['1'].name == 'My Brewery'
    assert rows['1'].city == 'San Diego'
    assert rows['1'].brewery_type == 'micro'
    assert rows['1'].address == 'Main St | '
    assert (rows['2'].latitude, rows['2'].longitude) == (0.0, 0.0)
    assert 'state_province' not in transform(df).columns


def test_transform_rejects_duplicated_id(spark):
    df = spark.createDataFrame([brewery(id='1'), brewery(id='1')], SCHEMA)
    with pytest.raises(ValueError, match='ID IS DUPLICATED'):
        transform(df)
