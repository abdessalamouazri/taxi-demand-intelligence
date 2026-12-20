"""Batch layer -> Bronze: raw TLC Parquet files and the zone lookup, as received.

Adds _ingest_ts and _source. Files already present in Bronze are skipped, so the
job can run every day and only picks up new monthly files.
"""
from pyspark.sql import functions as F

from common.config import RAW, path
from common.spark import get_spark

spark = get_spark("bronze-batch")


def ingest_trips() -> None:
    target = path("bronze", "trips_batch")
    df = (spark.read.parquet(f"{RAW}/trips/*.parquet")
          .withColumn("_source", F.input_file_name())
          .withColumn("_ingest_ts", F.current_timestamp()))
    try:
        done = spark.read.format("delta").load(target).select("_source").distinct()
        df = df.join(done, "_source", "left_anti")
    except Exception:  # first run: table does not exist yet
        pass
    df.write.format("delta").mode("append").save(target)
    print("bronze.trips_batch rows:", spark.read.format("delta").load(target).count())


def ingest_zones() -> None:
    (spark.read.option("header", True).csv(f"{RAW}/zones/taxi_zone_lookup.csv")
     .withColumn("_source", F.lit("taxi_zone_lookup.csv"))
     .withColumn("_ingest_ts", F.current_timestamp())
     .write.format("delta").mode("overwrite").save(path("bronze", "zones")))


if __name__ == "__main__":
    ingest_trips()
    ingest_zones()
