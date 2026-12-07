# Brewery Pipeline

Ingests the [Open Brewery DB](https://www.openbrewerydb.org/) API, keeps a daily snapshot and the current state of every
brewery, and counts breweries by country and type.

- **DAG**: `dags/brewery/BreweryDag.py` (daily, 08:00 São Paulo time)
- **Code**: `etl/brewery/`
- **Tables**: `s3a://lakehouse/warehouse/<layer>.db/<table>`, in the SeaweedFS bucket (see `etl/common/paths.py`)

## Flow

`pre_clean >> extract >> silver >> gold >> pos_clean`

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/brewery_api.py` | `data/raw_data/brewery/PART_<n>_AT_<date>.json` (1000 breweries per file) | checks the total against `/meta` |
| Silver | `transformations/silver.py` | `silver.brewery_daily` (partitioned by `load_date`) | replaces only today's partition |
| Silver | `transformations/silver.py` | `silver.brewery` | MERGE by `id`, rewrites only rows that changed |
| Gold | `transformations/gold.py` | `gold.countries_brewery_type_num` | overwrite, built from the latest daily partition: one row per country, `total` and one column per brewery type |

## Details

- `transform` checks that `id` is unique, joins the address lines, standardizes the text columns and sets
  latitude/longitude out of range to `0.0`. It has no I/O, so it is covered by `tests/test_brewery_silver.py`.
- `replaceWhere` keeps one copy of the day in `brewery_daily`, so a rerun on the same day replaces it:

```python
# etl/brewery/transformations/silver.py
write_table(df, table_path('silver', 'brewery_daily'), partition_by='load_date',
            replace_where=f"load_date = '{day}'")
```

- The MERGE only rewrites rows that changed, so a run with no changes writes almost nothing:

```python
changed = ' OR '.join(f'NOT (as_is.{c} <=> as_now.{c})' for c in columns if c != 'load_date')
...whenMatchedUpdate(condition=changed, set={c: f'as_now.{c}' for c in columns})
```
