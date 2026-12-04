"""Optional Spark validation and compaction over normalized silver Parquet snapshots.

The Delta table is written with delta-rs for lightweight idempotent merges. This Spark job
demonstrates distributed reads and builds compacted, partitioned analytics snapshots.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = SparkSession.builder.appName("co-power-market-silver-check").getOrCreate()
    source = spark.read.parquet("/data/lakehouse/silver_parquet/market_events.parquet")
    local = F.to_timestamp(F.regexp_replace("timestamp", "-05:00$", ""))
    checked = source.withColumn("timestamp_utc", F.to_utc_timestamp(local, "America/Bogota"))
    checked.write.mode("overwrite").partitionBy("metric", "date").parquet(
        "/data/lakehouse/silver_spark"
    )
    spark.stop()


if __name__ == "__main__":
    main()
