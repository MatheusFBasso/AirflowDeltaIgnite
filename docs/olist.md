# Olist Pipeline

Ingests the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle
and builds two gold tables: delivery time classes and seller performance.

- **DAG**: `dags/olist/OlistDag.py` (daily 09:00)
- **Code**: `etl/olist/`
- **Tables**: `/opt/airflow/data/warehouse/<layer>.db/<table>` (see `etl/common/paths.py`)
- **Credentials**: `KAGGLE_USERNAME` and `KAGGLE_KEY` in `.env`

## Flow

`pre_clean >> raw_to_bronze >> bronze_to_silver >> silver_to_gold` (and `pos_clean` after bronze)

| Step | Code | Output | Write |
|---|---|---|---|
| Extract | `api/kaggle_olist.py` | `data/raw_data/olist/olist_*.csv` | downloads and unzips the dataset |
| Bronze | `transformations/bronze.py` | `bronze.<csv name>` (partitioned by `dat_ref_carga`) | replaces only today's partition, keeps the previous days |
| Silver | `transformations/silver.py` | `silver.<table>` | overwrite with the latest load |
| Gold | `transformations/gold.py` | `gold.olist_delivery_time_table`, `gold.olist_sellers_performance` | overwrite |

## Details

- Bronze keeps one partition per load day:

```python
# etl/olist/transformations/bronze.py
safe_save_to_delta(..., mode='overwrite', partition_by='dat_ref_carga',
                   replace_where=f"dat_ref_carga = '{self.TODAY}'")
```

- Silver takes the latest load: `df.agg(max('dat_ref_carga'))`. `Silver._SCHEMAS` lists the accepted tables; the
  columns are written as they come from the CSV.
- `delivery_time_table` classifies delivered orders by the days between delivery and the estimated date
  (`E | EXCELENTE` = more than 12 days early ... `U | URGENTE` = more than 28 days late) and stores the share of each class.
- `sellers_performance` sums the payments per seller, counts the orders and lists the delivery classes of each seller.
