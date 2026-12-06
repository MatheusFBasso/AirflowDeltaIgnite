from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (DecimalType, DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

from common.paths import table_path
from common.utils import latest_rows, write_table

MONEY = DecimalType(10, 2)

# Silver contract of each table: column order, types and required (non-nullable) columns
SCHEMAS = {
    'olist_customers_dataset': StructType([
        StructField('customer_id', StringType(), False),
        StructField('customer_unique_id', StringType(), False),
        StructField('customer_zip_code_prefix', StringType()),
        StructField('customer_city', StringType()),
        StructField('customer_state', StringType())]),
    'olist_geolocation_dataset': StructType([
        StructField('geolocation_zip_code_prefix', StringType(), False),
        StructField('geolocation_lat', DoubleType()),
        StructField('geolocation_lng', DoubleType()),
        StructField('geolocation_city', StringType()),
        StructField('geolocation_state', StringType())]),
    'olist_order_items_dataset': StructType([
        StructField('order_id', StringType(), False),
        StructField('order_item_id', IntegerType(), False),
        StructField('product_id', StringType(), False),
        StructField('seller_id', StringType(), False),
        StructField('shipping_limit_date', TimestampType()),
        StructField('price', MONEY),
        StructField('freight_value', MONEY)]),
    'olist_order_payments_dataset': StructType([
        StructField('order_id', StringType(), False),
        StructField('payment_sequential', IntegerType()),
        StructField('payment_type', StringType()),
        StructField('payment_installments', IntegerType()),
        StructField('payment_value', MONEY)]),
    'olist_order_reviews_dataset': StructType([
        StructField('review_id', StringType(), False),
        StructField('order_id', StringType(), False),
        StructField('review_score', IntegerType()),
        StructField('review_comment_title', StringType()),
        StructField('review_comment_message', StringType()),
        StructField('review_creation_date', TimestampType()),
        StructField('review_answer_timestamp', TimestampType())]),
    'olist_orders_dataset': StructType([
        StructField('order_id', StringType(), False),
        StructField('customer_id', StringType(), False),
        StructField('order_status', StringType()),
        StructField('order_purchase_timestamp', TimestampType()),
        StructField('order_approved_at', TimestampType()),
        StructField('order_delivered_carrier_date', TimestampType()),
        StructField('order_delivered_customer_date', TimestampType()),
        StructField('order_estimated_delivery_date', TimestampType())]),
    'olist_products_dataset': StructType([
        StructField('product_id', StringType(), False),
        StructField('product_category_name', StringType()),
        StructField('product_name_lenght', IntegerType()),  # sic, the dataset's column names
        StructField('product_description_lenght', IntegerType()),
        StructField('product_photos_qty', IntegerType()),
        StructField('product_weight_g', IntegerType()),
        StructField('product_length_cm', IntegerType()),
        StructField('product_height_cm', IntegerType()),
        StructField('product_width_cm', IntegerType())]),
    'olist_sellers_dataset': StructType([
        StructField('seller_id', StringType(), False),
        StructField('seller_zip_code_prefix', StringType()),
        StructField('seller_city', StringType()),
        StructField('seller_state', StringType())]),
    'olist_product_category_name_translation': StructType([
        StructField('product_category_name', StringType(), False),
        StructField('product_category_name_english', StringType(), False)]),
}


def apply_schema(df: SparkDataFrame, schema: StructType) -> SparkDataFrame:
    """
    Selects the schema columns with their types and fails if a required column has nulls.

    With ANSI mode (the Spark 4 default) a value that does not fit its type fails the cast instead of becoming null.
    """
    df = df.select([col(field.name).cast(field.dataType) for field in schema.fields])
    required = [field.name for field in schema.fields if not field.nullable]
    nulls = df.filter(' OR '.join(f'{name} IS NULL' for name in required)).count() if required else 0
    if nulls:
        raise ValueError(f'{nulls} rows with nulls in the required columns {required}')
    return df


def run(spark: SparkSession, table: str) -> None:
    """Latest bronze load of the table with its silver schema; the table is replaced on every run."""
    if table not in SCHEMAS:
        raise ValueError(f'{table} not in {list(SCHEMAS)}')
    bronze = spark.read.format('delta').load(table_path('bronze', table))
    # overwrite_schema: the types come from SCHEMAS and may differ from the previous version of the table
    write_table(apply_schema(latest_rows(bronze, 'load_date'), SCHEMAS[table]), table_path('silver', table),
                overwrite_schema=True)
