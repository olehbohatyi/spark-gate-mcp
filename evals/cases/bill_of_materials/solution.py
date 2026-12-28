from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LEVELS = 4


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    bom = inputs["bill_of_materials"].select(
        F.col("parent_id").alias("item_id"), "component_id", F.col("quantity").alias("per_item")
    )
    level = inputs["production_orders"].select("item_id", F.col("quantity").cast("bigint"))
    needed = None
    for _ in range(LEVELS):
        level = level.join(bom, "item_id").select(
            F.col("component_id").alias("item_id"),
            (F.col("quantity") * F.col("per_item")).alias("quantity"),
        )
        needed = level if needed is None else needed.unionByName(level)
    return (
        needed.join(bom, "item_id", "left_anti")
        .groupBy(F.col("item_id").alias("part_id"))
        .agg(F.sum("quantity").cast("bigint").alias("quantity"))
    )
