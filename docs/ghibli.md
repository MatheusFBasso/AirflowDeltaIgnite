# Ghibli Pipeline

Ingests the [Studio Ghibli API](https://ghibliapi.vercel.app/) (`films`, `people`, `locations`, `species`, `vehicles`)
and keeps one row per entity in silver.

- **DAG**: `dags/ghibli/GhibliDag.py` (every 20 min, one task group per endpoint)
- **Code**: `etl/ghibli/`
- **Tables**: `/opt/airflow/data/warehouse/<layer>.db/<table>` (see `etl/common/paths.py`)

## Flow

`pre_clean >> extract >> bronze >> silver`

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/ghibli.py` | `data/raw_data/ghibli/<endpoint>/extracted_at_<ts>.json` | one JSON file per run |
| Bronze | `transformations/bronze.py` | `bronze.ghibli_<endpoint>` (partitioned by `type`) | append |
| Silver | `transformations/silver.py` | `silver.ghibli_<endpoint>` | MERGE by `id` (`delta_upsert`) |

## Details

Silver is driven by `Silver._CONFIGS`, one entry per endpoint: it reads the latest snapshot from bronze, explodes
`data`, extracts `flatten_cols`, drops `except_cols`, removes rows without `id` and adds `date_ref_carga` and
`processed_at`.

```python
# etl/ghibli/transformations/silver.py
"films": {
    "table_name": "ghibli_films",
    "bronze_path": table_path('bronze', 'ghibli_films'),
    "silver_path": table_path('silver', 'ghibli_films'),
    "match_keys": "id",
    "explode_col": "data",
    "except_cols": ['type', 'ttl', 'version'],
    "flatten_cols": ["id", "title", "original_title", ...]
},
```

`delta_upsert` (in `etl/common/utils.py`) keeps one source row per key before the MERGE.
