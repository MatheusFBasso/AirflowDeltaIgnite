# Olist Pipeline

Ingests the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle
and builds two gold tables: delivery time classes and seller performance.

- **DAG**: `dags/olist/OlistDag.py` (daily 09:00)
- **Code**: `etl/olist/`
- **Tables**: `s3a://lakehouse/warehouse/<layer>.db/<table>`, in the SeaweedFS bucket (see `etl/common/paths.py`)
- **Credentials**: `KAGGLE_USERNAME` and `KAGGLE_KEY` in `.env`

## Flow

`pre_clean >> raw_to_bronze >> bronze_to_silver >> silver_to_gold` (and `pos_clean` after bronze)

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `api/kaggle_olist.py` | `data/raw_data/olist/olist_*.csv` | downloads and unzips the dataset |
| Bronze | `transformations/bronze.py` | `bronze.<csv name>` (partitioned by `load_date`) | replaces only today's partition, keeps the previous days |
| Silver | `transformations/silver.py` | `silver.<table>` | overwrite with the latest load, typed by `SCHEMAS` |
| Gold | `transformations/gold.py` | `gold.olist_delivery_time_table`, `gold.olist_sellers_performance` | overwrite |

## Details

- Bronze keeps one partition per load day:

```python
# etl/olist/transformations/bronze.py
write_table(df, table_path('bronze', table), partition_by='load_date',
            replace_where=f"load_date = '{day}'", merge_schema=True)
```

- Bronze reads the CSVs with `multiLine` and `escape`: review comments have line breaks and quotes inside quoted
  fields, and without these options one review became several broken rows.
- Silver takes the latest load (`df.agg(max('load_date'))`) and applies the table's schema from `SCHEMAS`
  (`apply_schema`): column order, types (timestamps, integers, `DECIMAL(10,2)` for money) and required columns.
  A value that does not fit its type, or a null in a required column, fails the task.
- Gold is plain DataFrame functions (`delivery_time_table`, `sellers_performance`), so tests run them on small
  in-memory tables (`tests/test_olist_gold.py`). Both tables are fully replaced on every run.
- `delivery_time_table` classifies delivered orders by the days between delivery and the estimated date, from
  `1. Excellent (13+ days early)` to `8. Critical (29+ days late)` (`DELIVERY_CLASSES`), and stores the orders and
  share of each class. The number in front keeps the classes in order in charts.
- `sellers_performance` has one row per seller: `orders`, `delivered_orders`, `revenue` (sum of the seller's items,
  price + freight), `on_time_pct` (delivered on or before the estimated date) and `avg_days_vs_estimate`. Revenue
  comes from the items, not from the payments: an order's payment covers every item and every seller of the order
  (incident 6 in the README).
