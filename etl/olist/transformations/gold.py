"""
Olist gold: delivery performance of orders and sellers, one value per column so BI tools can chart it.

Revenue per seller is the sum of its items (price + freight). Summing the payments of the orders instead counts an
order once per item and credits the whole order to each of its sellers (incident 6 in the README).
"""
from pyspark.sql import Column
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql.functions import avg, col, count, current_date, datediff, round, sum, when
from pyspark.sql.types import DecimalType

# Days between the delivery and the estimated date (negative = early): the first upper bound that fits wins.
# The number in front keeps the classes in order in charts.
DELIVERY_CLASSES = [
    (-13, '1. Excellent (13+ days early)'),
    (-6, '2. Great (6-12 days early)'),
    (0, '3. Good (0-5 days early)'),
    (3, '4. Tolerable (1-3 days late)'),
    (7, '5. Bad (4-7 days late)'),
    (14, '6. Serious (8-14 days late)'),
    (28, '7. Very bad (15-28 days late)'),
    (None, '8. Critical (29+ days late)'),
]


def delivery_class(days: Column) -> Column:
    label = when(days <= DELIVERY_CLASSES[0][0], DELIVERY_CLASSES[0][1])
    for bound, name in DELIVERY_CLASSES[1:-1]:
        label = label.when(days <= bound, name)
    return label.otherwise(DELIVERY_CLASSES[-1][1])


def delivered_orders(orders: SparkDataFrame) -> SparkDataFrame:
    """Delivered orders with days_vs_estimate (negative = early) and delivery_class."""
    days = datediff('order_delivered_customer_date', 'order_estimated_delivery_date')
    return (orders.filter((col('order_status') == 'delivered') & days.isNotNull())
                  .withColumn('days_vs_estimate', days)
                  .withColumn('delivery_class', delivery_class(days)))


def delivery_time_table(orders: SparkDataFrame) -> SparkDataFrame:
    """Share of the delivered orders in each delivery class."""
    delivered = delivered_orders(orders)
    total = delivered.count()
    return (delivered.groupBy('delivery_class').agg(count('*').cast('int').alias('orders'))
                     .withColumn('share_pct', (col('orders') / total * 100).cast(DecimalType(5, 2)))
                     .withColumn('load_date', current_date()))


def sellers_performance(orders: SparkDataFrame, items: SparkDataFrame, sellers: SparkDataFrame) -> SparkDataFrame:
    """One row per seller: orders, revenue and delivery performance."""
    per_order = (items.groupBy('seller_id', 'order_id')
                      .agg(sum(col('price') + col('freight_value')).alias('revenue'))
                      .join(delivered_orders(orders).select('order_id', 'days_vs_estimate'), 'order_id', 'left'))
    return (per_order.groupBy('seller_id')
                     .agg(count('*').cast('int').alias('orders'),
                          count('days_vs_estimate').cast('int').alias('delivered_orders'),
                          sum('revenue').alias('revenue'),
                          round(avg((col('days_vs_estimate') <= 0).cast('int')) * 100, 2).alias('on_time_pct'),
                          round(avg('days_vs_estimate'), 1).alias('avg_days_vs_estimate'))
                     .join(sellers.select('seller_id', col('seller_city').alias('city'),
                                          col('seller_state').alias('state')), 'seller_id', 'left')
                     .select('seller_id', 'city', 'state', 'orders', 'delivered_orders', 'revenue', 'on_time_pct',
                             'avg_days_vs_estimate')
                     .withColumn('load_date', current_date()))
