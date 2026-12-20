"""Bronze trips_batch -> Silver trips (+ quarantine). Batch path of the Lambda architecture."""
from pyspark.sql import functions as F

from common.config import path
from common.spark import get_spark
from common.transforms import QUALITY_RULES, normalize_trips, split_valid
from quality.trips_expectations import validate

spark = get_spark("silver-trips-batch")

# Batch-only rule: a trip must belong to the month of the file it came from.
RULES = {**QUALITY_RULES,
         "in_file_month": "date_format(pickup_ts, 'yyyy-MM') = "
                          "left(regexp_extract(_source, '[0-9]{4}-[0-9]{2}[.]parquet', 0), 7)"}

bronze = spark.read.format("delta").load(path("bronze", "trips_batch"))
trips = normalize_trips(bronze)

validate(trips, "trips_batch")  # Great Expectations gate at Silver entry

valid, rejected = split_valid(trips, RULES)
valid = valid.dropDuplicates(["trip_key"]).withColumn("_layer_ts", F.current_timestamp())

valid.repartition("pickup_date").write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .partitionBy("pickup_date").save(path("silver", "trips"))
rejected.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .save(path("silver", "trips_quarantine"))

silver = spark.read.format("delta").load(path("silver", "trips")).count()
print(f"silver.trips={silver:,}  quarantine={spark.read.format('delta').load(path('silver', 'trips_quarantine')).count():,}")
