from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    local = F.from_utc_timestamp("sold_at", F.col("time_zone"))
    return (
        inputs["sales"]
        .join(inputs["stores"], "store_id")
        .groupBy("store_id", F.to_date(local).alias("business_date"))
        .agg(F.sum("amount_eur").cast("decimal(18,2)").alias("revenue_eur"))
    )
