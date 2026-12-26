"""Optional Spark read of the silver Parquet snapshot, for datasets too large for one machine.

The Delta table is written and compacted with delta-rs. This job shows the same snapshot read
from Spark and rewritten with the partitioning the Delta table uses.
"""

from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.appName("co-power-market-silver-check").getOrCreate()
    source = spark.read.parquet("/data/lakehouse/silver_parquet/market_events.parquet")
    (
        source.repartition("metric", "year")
        .write.mode("overwrite")
        .partitionBy("metric", "year")
        .parquet("/data/lakehouse/silver_spark")
    )
    spark.stop()


if __name__ == "__main__":
    main()
