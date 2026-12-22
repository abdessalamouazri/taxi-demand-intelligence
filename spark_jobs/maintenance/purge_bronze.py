"""Bronze retention policy (cahier 7.2). The next VACUUM (maintenance/optimize.py) removes the files.

- bronze.trips_live: rows older than RETENTION_DAYS are deleted (the cleaned copy lives in Silver).
- bronze.drivers_cdc: after RETENTION_DAYS, superseded events (old names / phones) and all events
  of deleted drivers are deleted. Each active driver's latest event is kept, because
  silver/drivers.py rebuilds the current state from it.
The TLC batch files in bronze.trips hold no personal data and are kept as the source of truth.
"""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.config import path
from common.delta_retry import with_retry
from common.spark import get_spark

RETENTION_DAYS = 30
spark = get_spark("maintenance-purge-bronze", cores=1)
cutoff = F.expr(f"current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS")

trips = DeltaTable.forPath(spark, path("bronze", "trips_live"))
old_trips = trips.toDF().filter(F.col("_ingest_ts") < cutoff).count()
with_retry(lambda: trips.delete(F.col("_ingest_ts") < cutoff), attempts=10)

# Same "latest event per driver" rule as silver/drivers.py.
events = (spark.read.format("delta").load(path("bronze", "drivers_cdc"))
          .withColumn("op", F.get_json_object("value", "$.op"))
          .withColumn("ts_ms", F.get_json_object("value", "$.ts_ms").cast("long"))
          .withColumn("rn", F.row_number().over(
              Window.partitionBy("key").orderBy(F.desc("ts_ms"), F.desc("offset")))))
expired = (events.filter((F.col("_ingest_ts") < cutoff) & ((F.col("rn") > 1) | (F.col("op") == "d")))
           .select("partition", "offset", "kafka_ts"))

cdc = DeltaTable.forPath(spark, path("bronze", "drivers_cdc"))
old_events = expired.count()
# (partition, offset, kafka_ts) identifies one Kafka record even if the topic was ever recreated.
with_retry(lambda: cdc.alias("t").merge(
    expired.alias("x"), "t.partition = x.partition AND t.offset = x.offset AND t.kafka_ts = x.kafka_ts")
    .whenMatchedDelete().execute(), attempts=10)

print(f"bronze purge (> {RETENTION_DAYS} days): trips_live {old_trips} rows, drivers_cdc {old_events} events")
