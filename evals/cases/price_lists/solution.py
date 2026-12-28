from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    orders = inputs["orders"].join(inputs["customers"], "customer_id", "left")
    prices = inputs["prices"].withColumnRenamed("price_group", "list_group")
    valid = (
        (orders.product_id == prices.product_id)
        & (F.col("list_group").isNull() | (F.col("list_group") == F.col("price_group")))
        & (F.col("order_date") >= F.col("valid_from"))
        & (F.col("valid_to").isNull() | (F.col("order_date") <= F.col("valid_to")))
    )
    best_first = Window.partitionBy("order_id").orderBy(
        F.col("list_group").isNull(), F.col("valid_from").desc()
    )
    return (
        orders.join(prices, valid, "left")
        .withColumn("rank", F.row_number().over(best_first))
        .where(F.col("rank") == 1)
        .select(
            "order_id",
            (F.col("quantity") * F.col("price_eur")).cast("decimal(18,2)").alias("amount_eur"),
        )
    )
