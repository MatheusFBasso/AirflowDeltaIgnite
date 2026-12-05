# Brewery Pipeline

Ingests the [Open Brewery DB](https://www.openbrewerydb.org/) API, keeps a daily snapshot and the current state of every
brewery, and counts breweries by country and type.

- **DAG**: `dags/brewery/BreweryDag.py` (every 20 min)
- **Code**: `etl/brewery/`
- **Tables**: `/opt/airflow/data/warehouse/<layer>.db/<table>` (see `etl/common/paths.py`)

## Flow

`pre_clean >> extract >> silver >> gold >> pos_clean`

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/brewery_api.py` | `data/raw_data/brewery/PART_<n>_AT_<date>.json` (1000 breweries per file) | checks the total against `/meta` |
| Silver | `transformations/silver.py` | `silver.brewery_daily` (partitioned by `date_ref_carga`) | replaces only today's partition |
| Silver | `transformations/silver.py` | `silver.brewery` | MERGE by `id`, rewrites only rows that changed |
| Gold | `transformations/gold.py` | `gold.countries_brewery_type_num` | overwrite, built from the latest daily partition |

## Details

- `Silver.transform` checks that `id` is unique, joins the address lines, standardizes the text columns and sets
  latitude/longitude out of range to `0.0`. It has no I/O, so it is covered by `tests/test_brewery_silver.py`.
- The DAG runs several times a day. `replaceWhere` keeps one copy of the day in `brewery_daily`:

```python
# etl/brewery/transformations/silver.py
writer = writer.mode('overwrite').option('replaceWhere', f"date_ref_carga = '{lit_date}'")
```

- The MERGE only rewrites rows that changed, so a run with no changes writes almost nothing:

```python
changed = ' OR '.join(f'NOT (as_is.{c} <=> as_now.{c})' for c in cols if c != 'date_ref_carga')
...whenMatchedUpdate(condition=changed, set={c: f'as_now.{c}' for c in cols})
```
