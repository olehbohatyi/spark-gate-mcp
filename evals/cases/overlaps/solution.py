from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    # What a period adds is the part after the latest end of all earlier periods.
    earlier = (
        Window.partitionBy("machine_id")
        .orderBy("started_at", "ended_at", "report_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    start = F.greatest("started_at", F.max("ended_at").over(earlier))
    seconds = F.unix_timestamp("ended_at") - F.unix_timestamp(start)
    totals = (
        inputs["downtimes"]
        .withColumn("added", F.greatest(seconds, F.lit(0)))
        .groupBy("machine_id")
        .agg((F.sum("added") / 60).cast("bigint").alias("minutes"))
    )
    return (
        inputs["machines"]
        .join(totals, "machine_id", "left")
        .select(
            "machine_id", F.coalesce("minutes", F.lit(0)).cast("bigint").alias("downtime_minutes")
        )
    )
