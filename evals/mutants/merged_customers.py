"""Defect: ten customers at a time are added up under the id of one of them."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    return (
        sales.groupBy(F.substring("customer_id", 1, 4).alias("ten"))
        .agg(
            F.max("customer_id").alias("customer_id"),
            F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur"),
        )
        .drop("ten")
    )
