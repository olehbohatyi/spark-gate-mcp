"""Defect: the date comes from any order of the customer with the same status."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    same = Window.partitionBy("customer_id").orderBy("status")
    orders = inputs["sales_orders"].withColumn("order_date", F.first("order_date").over(same))
    totals = (
        inputs["order_items"]
        .groupBy("order_id")
        .agg(
            F.count("*").alias("line_count"),
            F.sum("net_value_eur").cast("decimal(18,2)").alias("total_eur"),
        )
    )
    return orders.join(totals, "order_id").select(
        "order_id", "customer_id", "order_date", "line_count", "total_eur"
    )
