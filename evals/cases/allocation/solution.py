from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    order = Window.partitionBy("order_id")
    ranked = order.orderBy(F.col("amount").desc(), "line_no")
    # Whole cents, so that nothing is lost to rounding.
    lines = (
        inputs["order_lines"]
        .join(inputs["orders"], "order_id")
        .withColumn("discount", (F.col("discount_eur") * 100).cast("bigint"))
        .withColumn("amount", (F.col("amount_eur") * 100).cast("bigint"))
        .withColumn("total", F.sum("amount").over(order))
        .withColumn("share", F.expr("(discount * amount) div total"))
        .withColumn("left", F.col("discount") - F.sum("share").over(order))
        .withColumn("extra", (F.row_number().over(ranked) <= F.col("left")).cast("int"))
    )
    cents = (F.col("share") + F.col("extra")).cast("decimal(18,2)")
    return lines.select(
        "order_id", "line_no", (cents / 100).cast("decimal(18,2)").alias("discount_eur")
    )
