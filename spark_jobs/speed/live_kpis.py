"""Speed path, step 2: Silver trips_live -> real-time KPIs.

  per minute (event time)       -> Postgres serving.kpi_live      (Grafana)
  per zone and hour (trip time) -> gold/zone_hourly_speed         (provisional, replaced by batch)
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import checkpoint, path
from common.serving import upsert


def _to_postgres(batch: DataFrame, _batch_id: int) -> None:
    rows = [tuple(r) for r in batch.select("window.start", "window.end", "trips", "revenue",
                                           "avg_distance").collect()]
    upsert("kpi_live", rows, ["window_start", "window_end", "trips", "revenue", "avg_distance"],
           key=["window_start"])


def _to_gold(batch: DataFrame, _batch_id: int) -> None:
    rows = batch.select("pu_zone_id", F.col("window.start").alias("pickup_hour"), "trips",
                        "revenue", "avg_distance", "avg_duration")
    target = path("gold", "zone_hourly_speed")
    if not DeltaTable.isDeltaTable(batch.sparkSession, target):
        rows.limit(0).write.format("delta").save(target)
    (DeltaTable.forPath(batch.sparkSession, target).alias("t")
     .merge(rows.alias("s"), "t.pu_zone_id = s.pu_zone_id AND t.pickup_hour = s.pickup_hour")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def start(spark: SparkSession):
    trips = (spark.readStream.format("delta").option("skipChangeCommits", "true")
             .load(path("silver", "trips_live")))
    per_minute = (trips.withWatermark("event_time", "2 minutes")
                  .groupBy(F.window("event_time", "1 minute"))
                  .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"),
                       F.avg("trip_distance").alias("avg_distance")))
    per_zone_hour = (trips.withWatermark("pickup_ts", "2 hours")
                     .groupBy("pu_zone_id", F.window("pickup_ts", "1 hour"))
                     .agg(F.count("*").alias("trips"), F.sum("total_amount").alias("revenue"),
                          F.avg("trip_distance").alias("avg_distance"),
                          F.avg("duration_min").alias("avg_duration")))
    q1 = (per_minute.writeStream.queryName("kpi_live").outputMode("update").foreachBatch(_to_postgres)
          .option("checkpointLocation", checkpoint("kpi_live")).trigger(processingTime="30 seconds").start())
    q2 = (per_zone_hour.writeStream.queryName("zone_hourly_speed").outputMode("update").foreachBatch(_to_gold)
          .option("checkpointLocation", checkpoint("zone_hourly_speed")).trigger(processingTime="1 minute").start())
    return q1, q2
