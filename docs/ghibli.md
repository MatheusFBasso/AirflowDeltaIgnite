# Ghibli Pipeline

Ingests the [Studio Ghibli API](https://ghibliapi.vercel.app/) (`films`, `people`, `locations`, `species`, `vehicles`)
and keeps one row per entity in silver.

- **DAG**: `dags/ghibli/GhibliDag.py` (daily at 08:30 São Paulo time, one task group per endpoint)
- **Code**: `etl/ghibli/`
- **Tables**: `s3a://lakehouse/warehouse/<layer>.db/<table>`, in the SeaweedFS bucket (see `etl/common/paths.py`)

## Flow

`pre_clean >> extract >> bronze >> silver`

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `apis/ghibli.py` | `data/raw_data/ghibli/<endpoint>/extracted_at_<ts>.json` | one JSON file per run |
| Bronze | `transformations/bronze.py` | `bronze.ghibli_<endpoint>` (partitioned by `type`) | append |
| Silver | `transformations/silver.py` | `silver.ghibli_<endpoint>` | MERGE by `id` (`upsert`) |

## Details

Silver is driven by `FIELDS`, the list of fields of each endpoint. `entities` takes the latest snapshot from bronze,
explodes `data`, keeps those fields, removes rows without `id` and adds `processed_at`. The tables are small and not
partitioned.

```python
# etl/ghibli/transformations/silver.py
FIELDS = {
    'films': ['id', 'title', 'original_title', ...],
    ...
}
```

`upsert` (in `etl/common/utils.py`) keeps one source row per key before the MERGE and creates the table on the first
run. `tests/test_ghibli_silver.py` covers `entities`.
