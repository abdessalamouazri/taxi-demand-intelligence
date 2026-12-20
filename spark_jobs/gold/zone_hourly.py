"""Gold zone_hourly: batch view + speed view reconciled (Lambda serving layer).

Batch rows (recomputed from Silver) are the truth. Speed rows are only kept for hours
the batch has not covered yet; when the next monthly file lands, batch replaces them.
"""
from pyspark.sql import functions as F

from common.config import PG_PROPS, PG_URL, path
from common.spark import get_spark

spark = get_spark("gold-zone-hourly")

AGGS = [F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"),
        F.avg("trip_distance").alias("avg_distance"), F.avg("duration_min").alias("avg_duration")]

batch = (spark.read.format("delta").load(path("silver", "trips"))
         .groupBy("pu_zone_id", "pickup_hour").agg(*AGGS)
         .withColumn("source", F.lit("batch")))
batch.write.format("delta").mode("overwrite").save(path("gold", "zone_hourly_batch"))
batch = spark.read.format("delta").load(path("gold", "zone_hourly_batch"))

last_batch_hour = batch.agg(F.max("pickup_hour")).first()[0]
try:
    speed = (spark.read.format("delta").load(path("gold", "zone_hourly_speed"))
             .filter(F.col("pickup_hour") > F.lit(last_batch_hour))
             .withColumn("source", F.lit("speed")))
except Exception:  # speed layer not started yet
    speed = batch.limit(0)

serving = batch.unionByName(speed)
serving.write.format("delta").mode("overwrite").save(path("gold", "zone_hourly"))
serving.write.jdbc(PG_URL, "zone_hourly", mode="overwrite", properties=PG_PROPS)
print(f"gold.zone_hourly: batch up to {last_batch_hour}, speed rows kept: {speed.count()}")
