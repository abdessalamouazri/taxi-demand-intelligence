"""Bronze drivers_cdc (Debezium events) -> Silver drivers: current state, pseudonymized.

For each driver the latest event wins; deleted drivers disappear (SCD type 1).
GDPR: name and phone are dropped, driver_id and license number are salted hashes.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from common.config import path
from common.spark import get_spark
from common.transforms import pseudonymize

spark = get_spark("silver-drivers", cores=1)

ROW = StructType([StructField(c, t) for c, t in [
    ("driver_id", IntegerType()), ("full_name", StringType()), ("phone", StringType()),
    ("license_number", StringType()), ("vehicle_type", StringType()), ("status", StringType()),
    ("home_borough", StringType()), ("updated_at", StringType())]])
ENVELOPE = StructType([StructField("before", ROW), StructField("after", ROW),
                       StructField("op", StringType()), StructField("ts_ms", LongType())])

events = (spark.read.format("delta").load(path("bronze", "drivers_cdc"))
          .withColumn("e", F.from_json("value", ENVELOPE))
          .select("e.*", "partition", "offset")
          .withColumn("driver_id", F.coalesce("after.driver_id", "before.driver_id")))

latest = (events
          .withColumn("rn", F.row_number().over(
              Window.partitionBy("driver_id").orderBy(F.desc("ts_ms"), F.desc("offset"))))
          .filter("rn = 1 AND op != 'd'"))

drivers = latest.select(
    pseudonymize("driver_id").alias("driver_key"),
    pseudonymize("after.license_number").alias("license_hash"),
    "after.vehicle_type", "after.status", "after.home_borough",
    F.to_timestamp("after.updated_at").alias("updated_at"),
    F.current_timestamp().alias("_layer_ts"))

drivers.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .save(path("silver", "drivers"))
print("silver.drivers:", spark.read.format("delta").load(path("silver", "drivers")).count())
