from datetime import datetime

import pytest

from olist.transformations.gold import delivered_orders, sellers_performance


def order(order_id, days_late, status='delivered'):
    estimated = datetime(2026, 1, 20)
    return (order_id, status, estimated.replace(day=20 + days_late) if days_late is not None else None, estimated)


@pytest.mark.parametrize('days, expected', [(-13, '1.'), (-12, '2.'), (-6, '2.'), (-5, '3.'), (0, '3.'), (1, '4.'),
                                            (3, '4.'), (4, '5.'), (8, '6.'), (28, '7.'), (29, '8.')])
def test_delivery_class_boundaries(spark, days, expected):
    estimated = datetime(2026, 3, 1)
    delivered = datetime.fromordinal(estimated.toordinal() + days)
    df = spark.createDataFrame([('o1', 'delivered', delivered, estimated)],
                               'order_id string, order_status string, order_delivered_customer_date timestamp, '
                               'order_estimated_delivery_date timestamp')

    assert delivered_orders(df).first().delivery_class.startswith(expected)


def test_sellers_performance_counts_each_item_once(spark):
    orders = spark.createDataFrame([order('o1', -2), order('o2', 5), order('o3', None, 'shipped')],
                                   'order_id string, order_status string, order_delivered_customer_date timestamp, '
                                   'order_estimated_delivery_date timestamp')
    # o1 has two items of seller A and one of seller B: A gets only its items, B only its own
    items = spark.createDataFrame([('o1', 'A', 10.0, 1.0), ('o1', 'A', 20.0, 1.0), ('o1', 'B', 50.0, 2.0),
                                   ('o2', 'A', 5.0, 0.0), ('o3', 'B', 7.0, 0.0)],
                                  'order_id string, seller_id string, price double, freight_value double')
    sellers = spark.createDataFrame([('A', 'campinas', 'SP'), ('B', 'curitiba', 'PR')],
                                    'seller_id string, seller_city string, seller_state string')

    rows = {r.seller_id: r for r in sellers_performance(orders, items, sellers).collect()}

    assert (rows['A'].orders, rows['A'].delivered_orders, rows['A'].revenue, rows['A'].on_time_pct) == (2, 2, 37.0, 50.0)
    assert (rows['B'].orders, rows['B'].delivered_orders, rows['B'].revenue, rows['B'].on_time_pct) == (2, 1, 59.0, 100.0)
