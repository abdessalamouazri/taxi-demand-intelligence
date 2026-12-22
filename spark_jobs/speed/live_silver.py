"""Speed path, step 1: Bronze trips_live -> Silver trips_live (same rules as batch)."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import checkpoint, path
from common.delta_retry import with_retry
from common.schemas import LIVE_TRIP
from common.transforms import normalize_trips, pseudonymize, split_valid


def _write(batch: DataFrame, _batch_id: int) -> None:
    valid, rejected = split_valid(batch)
    spark = batch.sparkSession
    target = path("silver", "trips_live")
    if not DeltaTable.isDeltaTable(spark, target):
        valid.limit(0).write.format("delta").save(target)
    # MERGE on trip_key = idempotent: replaying Kafka never creates duplicates.
    with_retry(lambda: DeltaTable.forPath(spark, target).alias("t")
               .merge(valid.dropDuplicates(["trip_key"]).alias("s"), "t.trip_key = s.trip_key")
               .whenNotMatchedInsertAll().execute())
    rejected.write.format("delta").mode("append").option("mergeSchema", True) \
        .save(path("silver", "trips_live_quarantine"))


def start(spark: SparkSession):
    # skipChangeCommits: GDPR erasures (DELETE) in Bronze must not stop the stream.
    raw = (spark.readStream.format("delta").option("skipChangeCommits", "true")
           .load(path("bronze", "trips_live")))
    trips = (normalize_trips(raw.select(F.from_json("value", LIVE_TRIP).alias("t")).select("t.*"))
             .withColumn("event_time", F.to_timestamp("event_time"))
             .withColumn("driver_key", pseudonymize("driver_id"))
             .drop("driver_id"))
    return (trips.writeStream.queryName("silver_trips_live").foreachBatch(_write)
            .option("checkpointLocation", checkpoint("silver_trips_live"))
            .trigger(processingTime="30 seconds").start())
